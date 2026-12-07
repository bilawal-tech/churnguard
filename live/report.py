from __future__ import annotations

import argparse
from collections import defaultdict
import json
from pathlib import Path
import statistics


def load_metrics(path: Path) -> list[dict]:
    if not path.is_file():
        raise FileNotFoundError(f"Live metrics file not found: {path}")
    with path.open(encoding="utf-8") as metrics_file:
        return [
            json.loads(line)
            for line in metrics_file
            if line.strip()
        ]


def print_report(records: list[dict]) -> None:
    if not records:
        print("No live pipeline metrics found.")
        return

    by_stage = defaultdict(list)
    event_to_ui = []
    for record in records:
        by_stage[record["stage"]].append(record)
        if record.get("event_to_ui_seconds") is not None:
            event_to_ui.append(float(record["event_to_ui_seconds"]))

    print(
        f"{'Stage':<18} {'Median seconds':>15} {'Max seconds':>12} "
        f"{'Median events/s':>16} {'Max events/s':>14}"
    )
    for stage, entries in by_stage.items():
        seconds = [float(entry["seconds"]) for entry in entries]
        throughput = [
            float(entry["events_per_sec"])
            for entry in entries
            if entry.get("events_per_sec") is not None
        ]
        median_rate = f"{statistics.median(throughput):.2f}" if throughput else "N/A"
        max_rate = f"{max(throughput):.2f}" if throughput else "N/A"
        print(
            f"{stage:<18} {statistics.median(seconds):>15.2f} "
            f"{max(seconds):>12.2f} {median_rate:>16} {max_rate:>14}"
        )

    if event_to_ui:
        print(
            "Event-to-UI latency seconds: "
            f"median={statistics.median(event_to_ui):.2f}, "
            f"max={max(event_to_ui):.2f}"
        )
    else:
        print("Event-to-UI latency seconds: N/A")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Summarize live pipeline metrics")
    parser.add_argument("--metrics", default="data/live/metrics.jsonl")
    args = parser.parse_args(argv)
    print_report(load_metrics(Path(args.metrics)))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
