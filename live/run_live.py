from __future__ import annotations

import argparse
from datetime import date, datetime, timedelta, timezone
import json
import os
from pathlib import Path, PureWindowsPath
import re
import shlex
import sqlite3
import subprocess
import sys
import time

from simulator.common import ROOT, load_config
from simulator.run_history import TOPICS
from live.atomic import write_json_atomic

STAGES = (
    "simulator",
    "replay",
    "consumer",
    "bronze_sync",
    "silver",
    "gold",
    "churn_score",
    "tower_alerts",
    "tower_ml",
    "customer_tables",
    "tower_tables",
    "ui_data",
)

REQUIRED_UI_FILES = (
    "churn_scores.parquet",
    "customer_overview.parquet",
    "customer_city_summary.parquet",
    "customer_journey.parquet",
    "customer_daily_30d.parquet",
    "customer_tower_serving.parquet",
    "customer_offers.parquet",
    "tower_risk.parquet",
    "tower_alerts_history.parquet",
    "tower_risk_ml.parquet",
    "tower_alerts_combined.parquet",
    "tower_status.parquet",
    "tower_performance.parquet",
)


class StageError(RuntimeError):
    def __init__(self, stage: str, message: str, returncode: int = 1):
        super().__init__(f"Stage {stage!r} failed: {message}")
        self.returncode = returncode


def _wsl_path(path: Path) -> str:
    windows_path = PureWindowsPath(str(path.resolve()))
    drive = windows_path.drive.rstrip(":").lower()
    parts = windows_path.parts[1:]
    return f"/mnt/{drive}/" + "/".join(parts)


def _wsl_command(project_path: str, module: str, arguments: list[str]) -> list[str]:
    shell_parts = [
        "source ~/venvs/churnguard/bin/activate",
        f"cd {shlex.quote(project_path)}",
        "python -m " + " ".join(shlex.quote(value) for value in [module, *arguments]),
    ]
    return [
        "wsl",
        "-d",
        "Ubuntu-22.04",
        "-e",
        "bash",
        "-lc",
        " && ".join(shell_parts),
    ]


def build_stage_commands(
    project_root: Path,
    as_of_date: str,
    seconds_per_day: float,
    target_index: int,
    consumer_idle_ms: int = 30000,
) -> dict[str, list[str] | None]:
    python = sys.executable
    wsl_project = _wsl_path(project_root)

    def windows(module: str, *arguments: str) -> list[str]:
        return [python, "-m", module, *arguments]

    return {
        "simulator": windows(
            "simulator.run_history",
            "--live",
            "--seconds-per-day",
            str(seconds_per_day),
            "--stop-at-index",
            str(target_index),
        ),
        "replay": windows("ingestion.replay"),
        "consumer": windows(
            "ingestion.consumer",
            "--config",
            "config/config.yaml",
            "--idle-timeout-ms",
            str(consumer_idle_ms),
        ),
        "bronze_sync": windows(
            "silver.bronze_sync",
            "--since-date",
            as_of_date,
        ),
        "silver": _wsl_command(
            wsl_project,
            "silver.run",
            [
                "--incremental",
                "--since-date",
                as_of_date,
                "--max-event-date",
                as_of_date,
            ],
        ),
        "gold": _wsl_command(
            wsl_project,
            "gold.run",
            ["--scoring", "--scoring-date", as_of_date],
        ),
        "churn_score": _wsl_command(
            wsl_project,
            "churn_model.train",
            ["--score-only", "--scoring-date", as_of_date],
        ),
        "tower_alerts": _wsl_command(
            wsl_project,
            "tower_alerts.run",
            ["--as-of-date", as_of_date],
        ),
        "tower_ml": _wsl_command(
            wsl_project,
            "tower_ml.train",
            ["--score-only", "--as-of-date", as_of_date],
        ),
        "customer_tables": windows(
            "ui.customer_tables",
            "--as-of-date",
            as_of_date,
        ),
        "tower_tables": windows(
            "tower_tables.run",
            "--as-of-date",
            as_of_date,
        ),
        "ui_data": None,
    }


def _state_index(project_root: Path) -> int | None:
    state_path = project_root / "state" / "sim_state.db"
    if not state_path.is_file():
        return None
    database_uri = f"file:{state_path.as_posix()}?mode=ro"
    with sqlite3.connect(database_uri, uri=True) as connection:
        row = connection.execute(
            "SELECT value FROM sim_meta WHERE key = 'index'"
        ).fetchone()
    return int(row[0]) if row else None


def _target_index(index: int, history_days: int) -> int:
    boundary = history_days * 4
    start = max(index, boundary)
    return ((start // 4) + 1) * 4


def _as_of_date(config: dict, target_index: int) -> str:
    start = date.fromisoformat(str(config["start_date"]))
    last_band_day = (target_index - 1) // 4
    return (start + timedelta(days=last_band_day)).isoformat()


def _raw_file_sizes(project_root: Path) -> dict[str, int]:
    raw_dir = project_root / "data" / "raw"
    return {
        f"{topic}.jsonl": (
            (raw_dir / f"{topic}.jsonl").stat().st_size
            if (raw_dir / f"{topic}.jsonl").is_file()
            else 0
        )
        for topic in TOPICS
    }


def _new_event_summary(
    project_root: Path,
    start_sizes: dict[str, int],
) -> tuple[int, datetime | None]:
    count = 0
    latest = None
    raw_dir = project_root / "data" / "raw"
    for filename, start_size in start_sizes.items():
        path = raw_dir / filename
        if not path.is_file() or path.stat().st_size < start_size:
            raise RuntimeError(f"Append-only simulator file changed unexpectedly: {path}")
        with path.open("rb") as event_file:
            event_file.seek(start_size)
            for line in event_file:
                if not line.endswith(b"\n"):
                    continue
                count += 1
                event = json.loads(line.decode("utf-8"))
                for field in ("event_time", "event_ts", "timestamp", "ts"):
                    value = event.get(field)
                    if not isinstance(value, str):
                        continue
                    parsed = datetime.fromisoformat(value.replace("Z", "+00:00"))
                    if parsed.tzinfo is None:
                        parsed = parsed.replace(
                            tzinfo=timezone(timedelta(hours=5))
                        )
                    parsed = parsed.astimezone(timezone.utc)
                    if latest is None or parsed > latest:
                        latest = parsed
                    break
    return count, latest


def _append_metric(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.open("a", encoding="utf-8") as metrics_file:
        metrics_file.write(json.dumps(payload, ensure_ascii=False) + "\n")


def _render_command(command: list[str]) -> str:
    if os.name == "nt":
        return subprocess.list2cmdline(command)
    return shlex.join(command)


def _run_command(stage: str, command: list[str]) -> str:
    print(f"[{stage}] {_render_command(command)}")
    result = subprocess.run(
        command,
        cwd=ROOT,
        text=True,
        capture_output=True,
        check=False,
    )
    if result.stdout:
        print(result.stdout, end="" if result.stdout.endswith("\n") else "\n")
    if result.stderr:
        print(result.stderr, file=sys.stderr, end="" if result.stderr.endswith("\n") else "\n")
    if result.returncode:
        raise StageError(
            stage,
            f"command exited with status {result.returncode}",
            result.returncode,
        )
    return result.stdout or ""


def _summary_count(stage: str, output: str) -> int:
    patterns = {
        "replay": r"^Total:\s*sent\s+(\d+)\b",
        "consumer": r"^Batches:\s*\d+,\s*records:\s*(\d+)\b",
    }
    match = re.search(patterns[stage], output, re.MULTILINE)
    if match is None:
        expected = (
            "Total: sent N"
            if stage == "replay"
            else "Batches: ..., records: N, ..."
        )
        raise StageError(stage, f"could not find summary line {expected!r}")
    return int(match.group(1))


def _verify_ui_outputs(project_root: Path) -> None:
    ui_dir = project_root / "data" / "ui"
    missing = [name for name in REQUIRED_UI_FILES if not (ui_dir / name).is_file()]
    if missing:
        raise StageError("ui_data", f"missing Parquet outputs: {', '.join(missing)}")


def _validate_preflight(project_root: Path, skip_stages: set[str]) -> None:
    blockers = []
    artifact_stages = {
        "churn_score": project_root / "data" / "models" / "churn_model.joblib",
        "tower_ml": project_root / "data" / "models" / "tower_model.joblib",
    }
    for stage, artifact in artifact_stages.items():
        if stage not in skip_stages and not artifact.is_file():
            blockers.append(
                f"BLOCKER: {stage} requires a pre-trained artifact at {artifact}"
            )
    if blockers:
        raise StageError("preflight", "; ".join(blockers))


def _load_run_state(path: Path) -> dict | None:
    if not path.is_file():
        return None
    with path.open(encoding="utf-8") as source:
        state = json.load(source)
    if not isinstance(state, dict):
        raise ValueError(f"Invalid live run state in {path}")
    return state


def _execute_cycle(
    *,
    project_root: Path,
    cycle: int,
    config: dict,
    seconds_per_day: float,
    consumer_idle_ms: int = 30000,
    skip_stages: set[str],
    state_path: Path,
    metrics_path: Path,
    pending: dict | None = None,
) -> None:
    if pending and pending.get("status") == "running":
        target_index = int(pending["target_index"])
        as_of_date = pending["as_of_date"]
        next_stage = int(pending.get("next_stage", 0))
        event_count = int(pending.get("events_count", 0))
        latest_event_time = pending.get("latest_event_time")
        start_sizes = pending.get("raw_start_sizes")
        replay_sent_count = int(pending.get("replay_sent_count", 0))
    else:
        state_index = _state_index(project_root)
        history_end = int(config["history_days"]) * 4
        if state_index is None or state_index < history_end:
            raise StageError(
                "simulator",
                "a completed historical simulator checkpoint is required; "
                "live mode will not regenerate or append the 180-day history",
            )
        target_index = _target_index(state_index, int(config["history_days"]))
        as_of_date = _as_of_date(config, target_index)
        next_stage = 0
        event_count = 0
        latest_event_time = None
        start_sizes = None
        replay_sent_count = 0
        pending = None

    commands = build_stage_commands(
        project_root,
        as_of_date,
        seconds_per_day,
        target_index,
        consumer_idle_ms,
    )
    state = {
        "cycle": cycle,
        "status": "running",
        "as_of_date": as_of_date,
        "target_index": target_index,
        "next_stage": next_stage,
        "events_count": event_count,
        "latest_event_time": latest_event_time,
        "raw_start_sizes": start_sizes,
        "replay_sent_count": replay_sent_count,
    }
    write_json_atomic(state_path, state)

    for stage_index in range(next_stage, len(STAGES)):
        stage = STAGES[stage_index]
        if stage in skip_stages:
            state["next_stage"] = stage_index + 1
            write_json_atomic(state_path, state)
            print(f"[{stage}] skipped")
            continue

        command = commands[stage]
        started = datetime.now(timezone.utc)
        timer = time.monotonic()
        if stage == "simulator":
            state["raw_start_sizes"] = _raw_file_sizes(project_root)
            write_json_atomic(state_path, state)
        if command is None:
            output = ""
            _verify_ui_outputs(project_root)
        else:
            output = _run_command(stage, command)
        seconds = time.monotonic() - timer
        ended = datetime.now(timezone.utc)

        if stage == "simulator":
            state["events_count"], latest = _new_event_summary(
                project_root,
                state["raw_start_sizes"],
            )
            state["latest_event_time"] = latest.isoformat() if latest else None
        stage_event_count = state["events_count"]
        if stage == "replay":
            replay_sent_count = _summary_count(stage, output)
            state["replay_sent_count"] = replay_sent_count
            stage_event_count = replay_sent_count
        elif stage == "consumer":
            stage_event_count = _summary_count(stage, output)
        record = {
            "cycle": cycle,
            "stage": stage,
            "started_at": started.isoformat(),
            "ended_at": ended.isoformat(),
            "seconds": seconds,
            "events_count": stage_event_count,
            "events_per_sec": (
                stage_event_count / seconds if seconds > 0 else None
            ),
        }
        if stage == "ui_data" and state["latest_event_time"]:
            event_time = datetime.fromisoformat(state["latest_event_time"])
            record["event_to_ui_seconds"] = (
                ended - event_time
            ).total_seconds()
        _append_metric(metrics_path, record)
        if (
            stage == "consumer"
            and stage_event_count == 0
            and replay_sent_count > 0
        ):
            raise StageError(
                "consumer",
                f"consumer wrote 0 records but replay sent {replay_sent_count}",
            )
        state["next_stage"] = stage_index + 1
        write_json_atomic(state_path, state)

    state["status"] = "complete"
    state["next_stage"] = 0
    write_json_atomic(state_path, state)
    print(f"Cycle {cycle} complete through {as_of_date}")


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Run one or more live pipeline cycles")
    parser.add_argument("--cycles", type=int, default=1)
    parser.add_argument("--seconds-per-day", type=float, default=600)
    parser.add_argument("--consumer-idle-ms", type=int, default=30000)
    parser.add_argument(
        "--skip-stage",
        action="append",
        nargs="+",
        choices=STAGES,
        default=[],
    )
    parser.add_argument("--dry-run", action="store_true")
    args = parser.parse_args(argv)
    if args.cycles < 1:
        parser.error("--cycles must be at least 1")
    if args.seconds_per_day <= 0:
        parser.error("--seconds-per-day must be greater than 0")
    if args.consumer_idle_ms < 0:
        parser.error("--consumer-idle-ms cannot be negative")

    project_root = ROOT
    if (project_root / "data" / "ui" / "_demo_backup").exists():
        print(
            "Live run refused: data/ui/_demo_backup exists; finish/clean up "
            "the demo using its own workflow first.",
            file=sys.stderr,
        )
        return 2

    config = load_config()
    live_dir = project_root / "data" / "live"
    state_path = live_dir / "run_state.json"
    metrics_path = live_dir / "metrics.jsonl"
    skip_stages = {stage for group in args.skip_stage for stage in group}

    if args.dry_run:
        state_index = _state_index(project_root)
        starting_index = (
            max(state_index, int(config["history_days"]) * 4)
            if state_index is not None
            else int(config["history_days"]) * 4
        )
        for cycle in range(1, args.cycles + 1):
            target_index = _target_index(starting_index, int(config["history_days"]))
            as_of_date = _as_of_date(config, target_index)
            commands = build_stage_commands(
                project_root,
                as_of_date,
                args.seconds_per_day,
                target_index,
                args.consumer_idle_ms,
            )
            for stage in STAGES:
                if stage in skip_stages:
                    print(f"[{stage}] skipped")
                elif commands[stage] is None:
                    print(f"[{stage}] verify required UI Parquet files")
                else:
                    print(f"[{stage}] {_render_command(commands[stage])}")
            starting_index = target_index
        return 0

    try:
        _validate_preflight(project_root, skip_stages)
    except StageError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        return exc.returncode

    completed = 0
    pending = _load_run_state(state_path)
    while completed < args.cycles:
        if pending and pending.get("status") == "running":
            cycle = int(pending["cycle"])
        else:
            cycle = int(pending.get("cycle", 0)) + 1 if pending else 1
        _execute_cycle(
            project_root=project_root,
            cycle=cycle,
            config=config,
            seconds_per_day=args.seconds_per_day,
            consumer_idle_ms=args.consumer_idle_ms,
            skip_stages=skip_stages,
            state_path=state_path,
            metrics_path=metrics_path,
            pending=pending,
        )
        completed += 1
        pending = _load_run_state(state_path)
    return 0


if __name__ == "__main__":
    try:
        raise SystemExit(main())
    except StageError as exc:
        print(f"ERROR: {exc}", file=sys.stderr)
        raise SystemExit(exc.returncode)
