"""Replay local event JSONL files to Kafka with resumable checkpoints."""
import argparse
import json
import os
from pathlib import Path
import time

from ingestion.producer import EventProducer
from ingestion.settings import IngestionSettings, load_settings
from ingestion.topics import EVENT_TOPICS


def load_checkpoint(path: Path) -> dict[str, int]:
    if not path.exists():
        return {}
    with path.open(encoding="utf-8") as checkpoint_file:
        saved = json.load(checkpoint_file)
    if saved.get("format") == "byte_offsets_v1":
        return {
            filename: int(value["line"])
            for filename, value in saved["files"].items()
        }
    return {filename: int(offset) for filename, offset in saved.items()}


def _checkpoint_offsets(path: Path) -> dict[str, dict[str, int]]:
    if not path.exists():
        return {}
    with path.open(encoding="utf-8") as checkpoint_file:
        saved = json.load(checkpoint_file)
    if saved.get("format") != "byte_offsets_v1":
        return {}
    return saved["files"]


def _save_byte_checkpoint(
    path: Path,
    line_offsets: dict[str, int],
    byte_offsets: dict[str, int],
) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = path.with_suffix(path.suffix + ".tmp")
    state = {
        "format": "byte_offsets_v1",
        "files": {
            filename: {
                "line": line_offsets[filename],
                "byte": byte_offsets[filename],
            }
            for filename in line_offsets
        },
    }
    with temporary_path.open("w", encoding="utf-8") as checkpoint_file:
        json.dump(state, checkpoint_file, ensure_ascii=False)
    _replace_with_retry(temporary_path, path)


def _line_position(path: Path, line_offset: int) -> tuple[int, int]:
    byte_offset = 0
    lines_found = 0
    with path.open("rb") as event_file:
        for _ in range(line_offset):
            line = event_file.readline()
            if not line:
                break
            byte_offset = event_file.tell()
            lines_found += 1
    return byte_offset, lines_found


def _replace_with_retry(src: Path, dst: Path, tries: int = 10, delay: float = 0.2) -> None:
    """Windows par file kabhi kabhi kuch der lock rehti hai (antivirus, indexer)."""
    for attempt in range(tries):
        try:
            os.replace(src, dst)
            return
        except PermissionError:
            if attempt == tries - 1:
                raise
            time.sleep(delay * (attempt + 1))


def save_checkpoint(path: Path, state: dict[str, int]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary_path = path.with_suffix(path.suffix + ".tmp")
    with temporary_path.open("w", encoding="utf-8") as checkpoint_file:
        json.dump(state, checkpoint_file, ensure_ascii=False)
    _replace_with_retry(temporary_path, path)


def replay_jsonl(
    settings: IngestionSettings,
    producer: EventProducer | None = None,
    raw_dir: str | Path | None = None,
    checkpoint_path: str | Path | None = None,
    topics: list[str] | None = None,
    limit: int | None = None,
    chunk_size: int = 1000,
    follow: bool = False,
    poll_seconds: float = 1.0,
) -> dict[str, dict[str, int]]:
    selected_topics = EVENT_TOPICS if topics is None else topics
    unknown_topics = [topic for topic in selected_topics if topic not in EVENT_TOPICS]
    if unknown_topics:
        raise ValueError(f"Unknown event topics: {unknown_topics}")
    if chunk_size < 1:
        raise ValueError("chunk_size must be at least 1")
    if limit is not None and limit < 0:
        raise ValueError("limit cannot be negative")
    if poll_seconds <= 0:
        raise ValueError("poll_seconds must be greater than 0")

    source_dir = Path(raw_dir if raw_dir is not None else settings.raw_data_dir)
    state_path = Path(
        checkpoint_path
        if checkpoint_path is not None
        else settings.checkpoint_path
    )
    checkpoint = load_checkpoint(state_path)
    saved_offsets = _checkpoint_offsets(state_path)
    owns_producer = producer is None
    active_producer = producer if producer is not None else EventProducer(settings)
    stats = {
        topic: {"sent": 0, "dlq": 0, "skipped": 0}
        for topic in selected_topics
    }

    byte_offsets: dict[str, int] = {}
    for topic in selected_topics:
        filename = f"{topic}.jsonl"
        input_path = source_dir / filename
        saved = saved_offsets.get(filename)
        if (
            input_path.is_file()
            and saved is not None
            and int(saved["line"]) == checkpoint.get(filename, 0)
        ):
            byte_offsets[filename] = int(saved["byte"])
            stats[topic]["skipped"] = checkpoint.get(filename, 0)
        elif input_path.is_file():
            byte_offsets[filename], found = _line_position(
                input_path, checkpoint.get(filename, 0)
            )
            stats[topic]["skipped"] = found
        else:
            byte_offsets[filename] = 0

    def process_chunk(topic, filename, chunk):
        for _, line, _ in chunk:
            raw_line = line.decode("utf-8", errors="replace").rstrip("\r\n")
            try:
                event = json.loads(raw_line)
            except json.JSONDecodeError as exc:
                active_producer.write_dlq_raw(topic, raw_line, str(exc))
                stats[topic]["dlq"] += 1
                continue

            if not isinstance(event, dict):
                active_producer.write_dlq_raw(
                    topic, raw_line, "JSON record must be an object"
                )
                stats[topic]["dlq"] += 1
            elif active_producer.send_event(topic, event, async_batch=True):
                stats[topic]["sent"] += 1
            else:
                stats[topic]["dlq"] += 1

        active_producer.flush()
        pop_dlq = getattr(active_producer, "pop_async_dlq_count", None)
        if callable(pop_dlq):
            async_failed = pop_dlq(topic)
            if async_failed:
                stats[topic]["sent"] = max(0, stats[topic]["sent"] - async_failed)
                stats[topic]["dlq"] += async_failed
        checkpoint[filename] = chunk[-1][0] + 1
        byte_offsets[filename] = chunk[-1][2]
        _save_byte_checkpoint(state_path, checkpoint, byte_offsets)

    for filename, line_offset in checkpoint.items():
        if filename in byte_offsets:
            continue
        input_path = source_dir / filename
        saved = saved_offsets.get(filename)
        if (
            input_path.is_file()
            and saved is not None
            and int(saved["line"]) == line_offset
        ):
            byte_offsets[filename] = int(saved["byte"])
        elif input_path.is_file():
            byte_offsets[filename], _ = _line_position(input_path, line_offset)
        else:
            byte_offsets[filename] = 0

    try:
        while True:
            processed_by_topic = {}
            found_complete_line = False
            for topic in selected_topics:
                filename = f"{topic}.jsonl"
                input_path = source_dir / filename
                if not input_path.is_file():
                    continue

                chunk = []
                new_lines = 0
                next_line_number = checkpoint.get(filename, 0)
                with input_path.open("rb") as event_file:
                    event_file.seek(byte_offsets[filename])
                    while limit is None or new_lines < limit:
                        line = event_file.readline()
                        if not line or not line.endswith(b"\n"):
                            break
                        chunk.append((next_line_number, line, event_file.tell()))
                        next_line_number += 1
                        new_lines += 1
                        found_complete_line = True
                        if len(chunk) == chunk_size:
                            process_chunk(topic, filename, chunk)
                            chunk = []
                    if chunk:
                        process_chunk(topic, filename, chunk)
                processed_by_topic[topic] = new_lines

            limit_reached = limit is not None and all(
                processed_by_topic.get(topic, 0) >= limit
                for topic in selected_topics
            )
            if not follow or limit_reached:
                break
            if not found_complete_line:
                time.sleep(poll_seconds)
    finally:
        if owns_producer:
            active_producer.close()

    return stats


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default="config/config.yaml")
    parser.add_argument("--raw-dir")
    parser.add_argument("--checkpoint")
    parser.add_argument("--topics")
    parser.add_argument("--limit", type=int)
    parser.add_argument("--chunk-size", type=int, default=1000)
    parser.add_argument("--follow", action="store_true")
    parser.add_argument("--poll-seconds", type=float, default=1.0)
    args = parser.parse_args(argv)

    selected_topics = (
        [topic.strip() for topic in args.topics.split(",") if topic.strip()]
        if args.topics is not None
        else None
    )
    try:
        stats = replay_jsonl(
            load_settings(args.config),
            raw_dir=args.raw_dir,
            checkpoint_path=args.checkpoint,
            topics=selected_topics,
            limit=args.limit,
            chunk_size=args.chunk_size,
            follow=args.follow,
            poll_seconds=args.poll_seconds,
        )
    except KeyboardInterrupt:
        print("Replay stopped; completed chunks remain checkpointed.")
        return 130
    for topic, topic_stats in stats.items():
        print(
            f"{topic}: sent {topic_stats['sent']}, "
            f"DLQ {topic_stats['dlq']}, skipped {topic_stats['skipped']}"
        )

    totals = {
        key: sum(topic_stats[key] for topic_stats in stats.values())
        for key in ("sent", "dlq", "skipped")
    }
    print(
        f"Total: sent {totals['sent']}, DLQ {totals['dlq']}, "
        f"skipped {totals['skipped']}"
    )


if __name__ == "__main__":
    main()

