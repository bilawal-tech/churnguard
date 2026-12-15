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
    since_date: str | None = None,
) -> dict[str, list[str] | None]:
    python = sys.executable
    wsl_project = _wsl_path(project_root)
    silver_since_date = since_date or as_of_date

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
            silver_since_date,
        ),
        "silver": _wsl_command(
            wsl_project,
            "silver.run",
            [
                "--incremental",
                "--since-date",
                silver_since_date,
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
            ["--score-only", "--as-of-date", as_of_date],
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


def _catch_up_plan(
    config: dict,
    state_index: int | None,
    catch_up_date: date,
    max_days: int,
) -> dict:
    if state_index is None:
        raise StageError(
            "catch-up",
            "simulator state index is missing; initialize the simulator history first",
            returncode=2,
        )
    history_end = int(config["history_days"]) * 4
    if state_index < history_end:
        raise StageError(
            "catch-up",
            "a completed historical simulator checkpoint is required; "
            "catch-up will not regenerate or append the 180-day history",
            returncode=2,
        )

    start_date = date.fromisoformat(str(config["start_date"]))
    first_new_date = start_date + timedelta(days=state_index // 4)
    target_index = (catch_up_date - start_date).days * 4 + 4
    if target_index <= state_index:
        raise StageError(
            "catch-up",
            f"target {catch_up_date.isoformat()} is not after the current simulator state "
            f"({first_new_date.isoformat()})",
            returncode=2,
        )
    days = (catch_up_date - first_new_date).days + 1
    if days > max_days:
        raise StageError(
            "catch-up",
            f"range {first_new_date.isoformat()}..{catch_up_date.isoformat()} "
            f"contains {days} days; --max-days allows {max_days}",
            returncode=2,
        )
    return {
        "first_new_date": first_new_date.isoformat(),
        "last_date": catch_up_date.isoformat(),
        "days": days,
        "start_index": state_index,
        "target_index": target_index,
    }


def _resume_catch_up_plan(
    config: dict,
    pending: dict,
    state_index: int | None,
    catch_up_date: date,
) -> dict:
    if pending.get("mode") not in {"catch_up", "catch-up"}:
        raise StageError(
            "catch-up",
            "an incomplete live run_state exists; finish or resolve that "
            "cycle before catch-up",
            returncode=2,
        )

    start = date.fromisoformat(str(config["start_date"]))
    try:
        stored_end = pending.get("catch_up_to") or pending.get("as_of_date")
        if stored_end is None and pending.get("target_index") is not None:
            stored_end = _as_of_date(config, int(pending["target_index"]))
        if stored_end is None:
            raise ValueError("missing catch-up end date")
        last_date = date.fromisoformat(str(stored_end))
        target_index = int(
            pending.get("target_index")
            or ((last_date - start).days * 4 + 4)
        )
    except (KeyError, TypeError, ValueError) as exc:
        raise StageError(
            "catch-up",
            "BLOCKER: incomplete catch-up state is missing a usable "
            "catch_up_to/as_of_date; provide the original catch_up_to "
            "(or as_of_date) and, if unavailable, target_index in "
            "data/live/run_state.json",
            returncode=2,
        ) from exc

    if last_date != catch_up_date:
        raise StageError(
            "catch-up",
            f"incomplete catch-up targets {last_date.isoformat()}, not "
            f"{catch_up_date.isoformat()}; resume only with the original "
            "--catch-up-to date",
            returncode=2,
        )

    expected_target = (last_date - start).days * 4 + 4
    if target_index != expected_target:
        raise StageError(
            "catch-up",
            "BLOCKER: catch-up target_index does not match its saved "
            "catch_up_to/as_of_date and configured start_date",
            returncode=2,
        )

    first_date_value = pending.get("catch_up_from") or pending.get("since_date")
    saved_days = pending.get("days")
    if saved_days is not None:
        try:
            saved_days = int(saved_days)
            if saved_days < 1:
                raise ValueError
        except (TypeError, ValueError) as exc:
            raise StageError(
                "catch-up",
                "BLOCKER: saved catch-up days must be a positive integer; "
                "provide catch_up_from in data/live/run_state.json",
                returncode=2,
            ) from exc
    if first_date_value is None and saved_days is not None:
        first_date_value = (
            last_date - timedelta(days=saved_days - 1)
        ).isoformat()
    if (
        first_date_value is None
        and state_index is not None
        and pending.get("simulator_started_at") is None
        and pending.get("raw_start_sizes") is None
    ):
        try:
            next_stage = int(pending.get("next_stage", 0))
        except (TypeError, ValueError) as exc:
            raise StageError(
                "catch-up",
                "BLOCKER: next_stage in run_state.json is not an integer",
                returncode=2,
            ) from exc
        if next_stage == 0 and state_index < target_index:
            first_date_value = (
                start + timedelta(days=state_index // 4)
            ).isoformat()
    if first_date_value is None:
        raise StageError(
            "catch-up",
            "BLOCKER: cannot safely recover the catch-up start date from "
            "run_state.json; provide catch_up_from (or legacy since_date), "
            "or a saved days value, in data/live/run_state.json",
            returncode=2,
        )

    try:
        first_date = date.fromisoformat(str(first_date_value))
    except ValueError as exc:
        raise StageError(
            "catch-up",
            "BLOCKER: saved catch_up_from/since_date is not a valid "
            "YYYY-MM-DD date",
            returncode=2,
        ) from exc
    days = (last_date - first_date).days + 1
    if days < 1 or (saved_days is not None and int(saved_days) != days):
        raise StageError(
            "catch-up",
            "BLOCKER: saved catch-up range and days do not agree; verify "
            "catch_up_from, catch_up_to, and days in data/live/run_state.json",
            returncode=2,
        )
    try:
        next_stage = int(pending.get("next_stage", 0))
    except (TypeError, ValueError) as exc:
        raise StageError(
            "catch-up",
            "BLOCKER: next_stage in run_state.json is not an integer",
            returncode=2,
        ) from exc
    if next_stage < 0 or next_stage > len(STAGES):
        raise StageError(
            "catch-up",
            "BLOCKER: next_stage in run_state.json is outside the stage list",
            returncode=2,
        )
    return {
        "first_new_date": first_date.isoformat(),
        "last_date": last_date.isoformat(),
        "days": days,
        "start_index": state_index,
        "target_index": target_index,
        "next_stage": next_stage,
    }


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
        simulator_started_at = pending.get("simulator_started_at")
        simulator_ended_at = pending.get("simulator_ended_at")
        simulator_generation_seconds = pending.get(
            "simulator_generation_seconds"
        )
        intentional_wait_seconds = pending.get("intentional_wait_seconds")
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
        simulator_started_at = None
        simulator_ended_at = None
        simulator_generation_seconds = None
        intentional_wait_seconds = None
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
        "simulator_started_at": simulator_started_at,
        "simulator_ended_at": simulator_ended_at,
        "simulator_generation_seconds": simulator_generation_seconds,
        "intentional_wait_seconds": intentional_wait_seconds,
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
            simulator_started_at = started.isoformat()
            state["simulator_started_at"] = simulator_started_at
            start_index = _state_index(project_root)
            state["simulator_start_index"] = start_index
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
            simulator_ended_at = ended.isoformat()
            state["simulator_ended_at"] = simulator_ended_at
            bands = max(
                0,
                target_index - int(state.get("simulator_start_index") or 0),
            )
            intentional_wait_seconds = (
                bands * seconds_per_day / 4
                if int(state.get("simulator_start_index") or 0)
                >= int(config["history_days"]) * 4
                else 0.0
            )
            simulator_generation_seconds = max(
                0.0,
                seconds - intentional_wait_seconds,
            )
            state["intentional_wait_seconds"] = intentional_wait_seconds
            state["simulator_generation_seconds"] = simulator_generation_seconds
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
                stage_event_count / seconds
                if seconds > 0 and stage != "ui_data"
                else None
            ),
        }
        if stage == "simulator":
            record["simulator_started_at"] = simulator_started_at
            record["simulator_ended_at"] = simulator_ended_at
            record["simulator_generation_seconds"] = simulator_generation_seconds
            record["intentional_wait_seconds"] = intentional_wait_seconds
        if stage == "ui_data":
            record["simulator_started_at"] = state.get("simulator_started_at")
            record["simulator_ended_at"] = state.get("simulator_ended_at")
            record["ui_data_ended_at"] = ended.isoformat()
            record["latency_seconds"] = (
                (
                    ended
                    - datetime.fromisoformat(state["simulator_ended_at"])
                ).total_seconds()
                if state.get("simulator_ended_at")
                else None
            )
            record["total_cycle_seconds"] = (
                (
                    ended
                    - datetime.fromisoformat(state["simulator_started_at"])
                ).total_seconds()
                if state.get("simulator_started_at")
                else None
            )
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


def _execute_catch_up(
    *,
    project_root: Path,
    plan: dict,
    consumer_idle_ms: int,
    skip_stages: set[str],
    state_path: Path,
    metrics_path: Path,
    cycle: int,
    pending: dict | None = None,
) -> None:
    as_of_date = plan["last_date"]
    commands = build_stage_commands(
        project_root,
        as_of_date,
        0,
        plan["target_index"],
        consumer_idle_ms,
        since_date=plan["first_new_date"],
    )
    state = dict(pending or {})
    state.update({
        "cycle": cycle,
        "mode": "catch_up",
        "status": "running",
        "as_of_date": as_of_date,
        "catch_up_from": plan["first_new_date"],
        "catch_up_to": as_of_date,
        "since_date": plan["first_new_date"],
        "days": plan["days"],
        "target_index": plan["target_index"],
        "next_stage": int((pending or {}).get("next_stage", 0)),
        "events_count": int((pending or {}).get("events_count", 0)),
        "latest_event_time": (pending or {}).get("latest_event_time"),
        "raw_start_sizes": (pending or {}).get("raw_start_sizes"),
        "replay_sent_count": int((pending or {}).get("replay_sent_count", 0)),
        "simulator_started_at": (pending or {}).get("simulator_started_at"),
        "simulator_ended_at": (pending or {}).get("simulator_ended_at"),
    })
    write_json_atomic(state_path, state)

    replay_sent_before_retry = int(state["replay_sent_count"])
    replay_retry_returned_zero = False
    for stage_index in range(state["next_stage"], len(STAGES)):
        stage = STAGES[stage_index]
        if stage in skip_stages:
            state["next_stage"] = stage_index + 1
            write_json_atomic(state_path, state)
            print(f"[{stage}] skipped")
            continue

        started = datetime.now(timezone.utc)
        timer = time.monotonic()
        if stage == "simulator":
            state["simulator_started_at"] = started.isoformat()
            state["raw_start_sizes"] = _raw_file_sizes(project_root)
            write_json_atomic(state_path, state)
        command = commands[stage]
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
            state["simulator_ended_at"] = ended.isoformat()

        stage_event_count = state["events_count"]
        replay_sent_count = int(state["replay_sent_count"])
        if stage == "replay":
            replay_sent_count = _summary_count(stage, output)
            if replay_sent_count == 0 and replay_sent_before_retry > 0:
                replay_sent_count = replay_sent_before_retry
                replay_retry_returned_zero = True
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
                stage_event_count / seconds
                if seconds > 0 and stage != "ui_data"
                else None
            ),
        }
        if stage == "simulator":
            record.update(
                {
                    "simulator_started_at": state["simulator_started_at"],
                    "simulator_ended_at": state["simulator_ended_at"],
                    "simulator_generation_seconds": seconds,
                    "intentional_wait_seconds": 0.0,
                }
            )
        if stage == "ui_data":
            record.update(
                {
                    "simulator_started_at": state["simulator_started_at"],
                    "simulator_ended_at": state["simulator_ended_at"],
                    "ui_data_ended_at": ended.isoformat(),
                    "latency_seconds": (
                        (
                            ended
                            - datetime.fromisoformat(
                                state["simulator_ended_at"]
                            )
                        ).total_seconds()
                        if state["simulator_ended_at"]
                        else None
                    ),
                    "total_cycle_seconds": (
                        (
                            ended
                            - datetime.fromisoformat(
                                state["simulator_started_at"]
                            )
                        ).total_seconds()
                        if state["simulator_started_at"]
                        else None
                    ),
                }
            )
        _append_metric(metrics_path, record)

        if (
            stage == "consumer"
            and stage_event_count == 0
            and replay_sent_count > 0
            and not replay_retry_returned_zero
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
    print(
        f"Catch-up complete from {plan['first_new_date']} through {as_of_date} "
        f"({plan['days']} days)"
    )


def _print_catch_up_plan(
    project_root: Path,
    plan: dict,
    consumer_idle_ms: int,
    skip_stages: set[str],
    next_stage: int = 0,
) -> None:
    commands = build_stage_commands(
        project_root,
        plan["last_date"],
        0,
        plan["target_index"],
        consumer_idle_ms,
        since_date=plan["first_new_date"],
    )
    if next_stage:
        resume_stage = (
            STAGES[next_stage] if next_stage < len(STAGES) else "finalization"
        )
        print(
            f"RESUME from stage {resume_stage}, range "
            f"{plan['first_new_date']}..{plan['last_date']} "
            f"({plan['days']} days)"
        )
    for stage_index, stage in enumerate(STAGES):
        if stage_index < next_stage:
            print(f"[{stage}] before resume point (not rerun)")
            continue
        if stage in {
            "simulator",
            "replay",
            "consumer",
            "bronze_sync",
            "silver",
        }:
            stage_start = plan["first_new_date"]
            stage_end = plan["last_date"]
            stage_days = plan["days"]
        else:
            stage_start = stage_end = plan["last_date"]
            stage_days = 1
        day_label = "day" if stage_days == 1 else "days"
        prefix = (
            f"[{stage}] {stage_start}..{stage_end} ({stage_days} {day_label})"
        )
        if stage in skip_stages:
            print(f"{prefix}: skipped")
        elif commands[stage] is None:
            print(f"{prefix}: verify required UI Parquet files")
        else:
            print(f"{prefix}: {_render_command(commands[stage])}")


def _parse_iso_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(
            f"invalid date {value!r}; expected YYYY-MM-DD"
        ) from exc


def main(argv=None) -> int:
    parser = argparse.ArgumentParser(description="Run one or more live pipeline cycles")
    parser.add_argument("--cycles", type=int, default=1)
    parser.add_argument("--catch-up-to", type=_parse_iso_date)
    parser.add_argument("--max-days", type=int, default=90)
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
    if args.catch_up_to is not None and args.max_days < 1:
        parser.error("--max-days must be at least 1")
    if args.catch_up_to is not None and args.cycles != 1:
        parser.error("--catch-up-to cannot be combined with --cycles other than 1")
    if args.seconds_per_day < 0 or (
        args.seconds_per_day == 0 and args.catch_up_to is None
    ):
        parser.error(
            "--seconds-per-day must be greater than 0 outside catch-up and "
            "cannot be negative"
        )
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

    if args.catch_up_to is not None:
        resume = False
        try:
            state_index = _state_index(project_root)
            pending = _load_run_state(state_path)
            if pending and pending.get("status") == "running":
                plan = _resume_catch_up_plan(
                    config,
                    pending,
                    state_index,
                    args.catch_up_to,
                )
                resume = True
            else:
                plan = _catch_up_plan(
                    config,
                    state_index,
                    args.catch_up_to,
                    args.max_days,
                )
        except StageError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return exc.returncode

        if resume and plan["days"] > args.max_days:
            print(
                f"ERROR: Stage 'catch-up' failed: saved range contains "
                f"{plan['days']} days; --max-days allows {args.max_days}",
                file=sys.stderr,
            )
            return 2

        if args.dry_run:
            _print_catch_up_plan(
                project_root,
                plan,
                args.consumer_idle_ms,
                skip_stages,
                next_stage=plan.get("next_stage", 0) if resume else 0,
            )
            return 0

        try:
            _validate_preflight(project_root, skip_stages)
            cycle = (
                int(pending["cycle"])
                if resume
                else (int(pending.get("cycle", 0)) + 1 if pending else 1)
            )
            _execute_catch_up(
                project_root=project_root,
                plan=plan,
                consumer_idle_ms=args.consumer_idle_ms,
                skip_stages=skip_stages,
                state_path=state_path,
                metrics_path=metrics_path,
                cycle=cycle,
                pending=pending if resume else None,
            )
        except StageError as exc:
            print(f"ERROR: {exc}", file=sys.stderr)
            return exc.returncode
        return 0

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
