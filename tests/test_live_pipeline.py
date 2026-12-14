from __future__ import annotations

import json
from datetime import date, datetime, timezone
from pathlib import Path
import sys
from types import SimpleNamespace

import pandas as pd
import pytest

from live import run_live
from live.atomic import write_parquet_atomic


def test_dry_run_prints_pipeline_in_order_without_running_commands(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setattr(run_live, "ROOT", tmp_path)
    monkeypatch.setattr(
        run_live,
        "load_config",
        lambda: {"start_date": "2026-04-01", "history_days": 180},
    )
    monkeypatch.setattr(run_live, "_state_index", lambda _root: None)
    monkeypatch.setattr(
        run_live.subprocess,
        "run",
        lambda *args, **kwargs: pytest.fail("dry-run invoked a command"),
    )

    assert run_live.main(["--dry-run"]) == 0

    output = capsys.readouterr().out
    positions = [output.index(f"[{stage}]") for stage in run_live.STAGES]
    assert positions == sorted(positions)
    assert "silver.run --incremental --since-date 2026-09-28" in output
    assert "gold.run --scoring --scoring-date 2026-09-28" in output
    assert "churn_model.train --score-only --scoring-date 2026-09-28" in output
    assert (
        "ingestion.consumer --config config/config.yaml --idle-timeout-ms 30000"
        in output
    )
    assert "ui.customer_tables --as-of-date 2026-09-28" in output

    assert run_live.main(["--dry-run", "--consumer-idle-ms", "45000"]) == 0
    assert "--idle-timeout-ms 45000" in capsys.readouterr().out


def test_dry_run_skip_stage_omits_its_command(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(run_live, "ROOT", tmp_path)
    monkeypatch.setattr(
        run_live,
        "load_config",
        lambda: {"start_date": "2026-04-01", "history_days": 180},
    )
    monkeypatch.setattr(run_live, "_state_index", lambda _root: None)

    assert run_live.main(["--dry-run", "--skip-stage", "tower_ml"]) == 0

    output = capsys.readouterr().out
    assert "[tower_ml] skipped" in output
    assert "python -m tower_ml.train" not in output


def test_catch_up_dry_run_prints_inclusive_plan_without_running_commands(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setattr(run_live, "ROOT", tmp_path)
    monkeypatch.setattr(
        run_live,
        "load_config",
        lambda: {"start_date": "2026-04-01", "history_days": 180},
    )
    monkeypatch.setattr(run_live, "_state_index", lambda _root: 720)
    monkeypatch.setattr(
        run_live.subprocess,
        "run",
        lambda *args, **kwargs: pytest.fail("catch-up dry-run invoked a command"),
    )

    assert run_live.main(
        [
            "--catch-up-to",
            "2026-09-30",
            "--dry-run",
            "--seconds-per-day",
            "0",
        ]
    ) == 0

    output = capsys.readouterr().out
    assert "[simulator] 2026-09-28..2026-09-30 (3 days)" in output
    assert "[silver] 2026-09-28..2026-09-30 (3 days)" in output
    assert "--seconds-per-day 0" in output
    assert "silver.bronze_sync --since-date 2026-09-28" in output
    assert "silver.run --incremental --since-date 2026-09-28" in output
    assert "--max-event-date 2026-09-30" in output
    assert "gold.run --scoring --scoring-date 2026-09-30" in output
    assert "[gold] 2026-09-30..2026-09-30 (1 day)" in output
    assert "tower_ml.train --score-only --as-of-date 2026-09-30" in output
    assert "BLOCKER:" not in output


def test_catch_up_rejects_range_over_limit(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(run_live, "ROOT", tmp_path)
    monkeypatch.setattr(
        run_live,
        "load_config",
        lambda: {"start_date": "2026-04-01", "history_days": 180},
    )
    monkeypatch.setattr(run_live, "_state_index", lambda _root: 720)

    assert run_live.main(
        ["--catch-up-to", "2026-12-30", "--dry-run", "--max-days", "90"]
    ) == 2
    assert "contains 94 days; --max-days allows 90" in capsys.readouterr().err


def test_catch_up_accepts_exact_day_limit():
    plan = run_live._catch_up_plan(
        {"start_date": "2026-04-01", "history_days": 180},
        720,
        date(2026, 12, 26),
        90,
    )

    assert plan["days"] == 90
    assert plan["first_new_date"] == "2026-09-28"
    assert plan["last_date"] == "2026-12-26"


def test_catch_up_refuses_incomplete_run_state(tmp_path, monkeypatch, capsys):
    live_dir = tmp_path / "data" / "live"
    live_dir.mkdir(parents=True)
    (live_dir / "run_state.json").write_text(
        '{"status":"running","cycle":1}', encoding="utf-8"
    )
    monkeypatch.setattr(run_live, "ROOT", tmp_path)
    monkeypatch.setattr(
        run_live,
        "load_config",
        lambda: {"start_date": "2026-04-01", "history_days": 180},
    )
    monkeypatch.setattr(run_live, "_state_index", lambda _root: 720)
    monkeypatch.setattr(
        run_live.subprocess,
        "run",
        lambda *args, **kwargs: pytest.fail(
            "catch-up ran a stage with an incomplete run_state"
        ),
    )

    assert run_live.main(
        ["--catch-up-to", "2026-09-30"]
    ) == 2
    assert "incomplete live run_state exists" in capsys.readouterr().err


def _write_interrupted_catch_up_state(path, **updates):
    state = {
        "cycle": 6,
        "mode": "catch-up",
        "status": "running",
        "as_of_date": "2026-12-10",
        "since_date": "2026-11-13",
        "days": 28,
        "target_index": 1016,
        "next_stage": 1,
        "events_count": 2985779,
        "latest_event_time": "2026-12-10T18:00:00+00:00",
        "replay_sent_count": 5,
        "simulator_started_at": "2026-12-12T03:43:16+00:00",
        "simulator_ended_at": "2026-12-12T04:15:13+00:00",
    }
    state.update(updates)
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(state), encoding="utf-8")
    return state


def test_catch_up_resumes_saved_range_without_rerunning_simulator(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setattr(run_live, "ROOT", tmp_path)
    monkeypatch.setattr(
        run_live,
        "load_config",
        lambda: {"start_date": "2026-04-01", "history_days": 180},
    )
    monkeypatch.setattr(run_live, "_state_index", lambda _root: 1016)

    state_path = tmp_path / "data" / "live" / "run_state.json"
    _write_interrupted_catch_up_state(state_path)
    ui_dir = tmp_path / "data" / "ui"
    ui_dir.mkdir(parents=True)
    for filename in run_live.REQUIRED_UI_FILES:
        (ui_dir / filename).touch()
    model_dir = tmp_path / "data" / "models"
    model_dir.mkdir(parents=True)
    (model_dir / "churn_model.joblib").touch()
    (model_dir / "tower_model.joblib").touch()

    modules = []

    def fake_subprocess_run(command, **_kwargs):
        if command[0] == sys.executable:
            module = command[2]
        else:
            module = command[-1].split("python -m ", 1)[1].split()[0]
        modules.append(module)
        stdout = ""
        if module == "ingestion.replay":
            stdout = "Total: sent 0, DLQ 0, skipped 0"
        elif module == "ingestion.consumer":
            stdout = "Batches: 0, records: 0, DLQ: 0, S3 objects: 0"
        elif module == "silver.bronze_sync":
            assert command[command.index("--since-date") + 1] == "2026-11-13"
        elif module == "silver.run":
            assert "--since-date 2026-11-13" in command[-1]
            assert "--max-event-date 2026-12-10" in command[-1]
        elif module in {"gold.run", "churn_model.train"}:
            assert "2026-12-10" in command[-1]
        return SimpleNamespace(returncode=0, stdout=stdout, stderr="")

    monkeypatch.setattr(run_live.subprocess, "run", fake_subprocess_run)
    assert run_live.main(["--catch-up-to", "2026-12-10"]) == 0

    assert modules == [
        "ingestion.replay",
        "ingestion.consumer",
        "silver.bronze_sync",
        "silver.run",
        "gold.run",
        "churn_model.train",
        "tower_alerts.run",
        "tower_ml.train",
        "ui.customer_tables",
        "tower_tables.run",
    ]
    state = json.loads(state_path.read_text(encoding="utf-8"))
    assert state["status"] == "complete"
    assert state["mode"] == "catch_up"
    assert state["catch_up_from"] == "2026-11-13"
    assert state["catch_up_to"] == "2026-12-10"
    assert state["replay_sent_count"] == 5
    metrics_path = tmp_path / "data" / "live" / "metrics.jsonl"
    records = [
        json.loads(line)
        for line in metrics_path.read_text(encoding="utf-8").splitlines()
    ]
    assert [record["events_count"] for record in records[:2]] == [5, 0]
    assert "Catch-up complete from 2026-11-13 through 2026-12-10" in (
        capsys.readouterr().out
    )


def test_catch_up_resume_dry_run_shows_remaining_plan(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(run_live, "ROOT", tmp_path)
    monkeypatch.setattr(
        run_live,
        "load_config",
        lambda: {"start_date": "2026-04-01", "history_days": 180},
    )
    monkeypatch.setattr(run_live, "_state_index", lambda _root: 1016)
    state_path = tmp_path / "data" / "live" / "run_state.json"
    _write_interrupted_catch_up_state(state_path)
    monkeypatch.setattr(
        run_live.subprocess,
        "run",
        lambda *args, **kwargs: pytest.fail("resume dry-run invoked a command"),
    )

    assert run_live.main(
        ["--catch-up-to", "2026-12-10", "--dry-run"]
    ) == 0
    output = capsys.readouterr().out
    assert "RESUME from stage replay, range 2026-11-13..2026-12-10 (28 days)" in output
    assert "[simulator] before resume point (not rerun)" in output
    assert "[replay] 2026-11-13..2026-12-10 (28 days)" in output


def test_catch_up_resume_rejects_different_target_date(tmp_path, monkeypatch, capsys):
    monkeypatch.setattr(run_live, "ROOT", tmp_path)
    monkeypatch.setattr(
        run_live,
        "load_config",
        lambda: {"start_date": "2026-04-01", "history_days": 180},
    )
    monkeypatch.setattr(run_live, "_state_index", lambda _root: 1016)
    _write_interrupted_catch_up_state(
        tmp_path / "data" / "live" / "run_state.json"
    )
    monkeypatch.setattr(
        run_live.subprocess,
        "run",
        lambda *args, **kwargs: pytest.fail("mismatched resume invoked a command"),
    )

    assert run_live.main(["--catch-up-to", "2026-12-11"]) == 2
    assert "resume only with the original --catch-up-to date" in capsys.readouterr().err


def test_catch_up_resume_without_saved_range_reports_blocker(
    tmp_path, monkeypatch, capsys
):
    monkeypatch.setattr(run_live, "ROOT", tmp_path)
    monkeypatch.setattr(
        run_live,
        "load_config",
        lambda: {"start_date": "2026-04-01", "history_days": 180},
    )
    monkeypatch.setattr(run_live, "_state_index", lambda _root: 1016)
    state_path = tmp_path / "data" / "live" / "run_state.json"
    _write_interrupted_catch_up_state(
        state_path,
        since_date=None,
        days=None,
    )
    monkeypatch.setattr(
        run_live.subprocess,
        "run",
        lambda *args, **kwargs: pytest.fail("range-less resume invoked a command"),
    )

    assert run_live.main(["--catch-up-to", "2026-12-10"]) == 2
    error = capsys.readouterr().err
    assert "BLOCKER: cannot safely recover the catch-up start date" in error
    assert "catch_up_from" in error
    assert "days" in error


def test_catch_up_executes_ordered_stages_with_fake_subprocess(
    tmp_path, monkeypatch
):
    monkeypatch.setattr(run_live, "ROOT", tmp_path)
    monkeypatch.setattr(
        run_live,
        "load_config",
        lambda: {"start_date": "2026-04-01", "history_days": 180},
    )
    monkeypatch.setattr(run_live, "_state_index", lambda _root: 720)

    raw_dir = tmp_path / "data" / "raw"
    raw_dir.mkdir(parents=True)
    for topic in run_live.TOPICS:
        (raw_dir / f"{topic}.jsonl").touch()
    ui_dir = tmp_path / "data" / "ui"
    ui_dir.mkdir(parents=True)
    for filename in run_live.REQUIRED_UI_FILES:
        (ui_dir / filename).touch()
    model_dir = tmp_path / "data" / "models"
    model_dir.mkdir(parents=True)
    (model_dir / "churn_model.joblib").touch()
    (model_dir / "tower_model.joblib").touch()
    modules = []

    def fake_subprocess_run(command, **_kwargs):
        if command[0] == sys.executable:
            module = command[2]
        else:
            command_text = command[-1]
            module = command_text.split("python -m ", 1)[1].split()[0]
        modules.append(module)
        stdout = ""
        if module == "simulator.run_history":
            assert command[command.index("--seconds-per-day") + 1] == "0"
            for topic in run_live.TOPICS:
                with (raw_dir / f"{topic}.jsonl").open(
                    "a", encoding="utf-8"
                ) as event_file:
                    event_file.write(
                        '{"event_time":"2026-09-28T10:00:00+05:00"}\n'
                    )
        elif module == "ingestion.replay":
            stdout = "Total: sent 9, DLQ 0, skipped 0"
        elif module == "ingestion.consumer":
            stdout = "Batches: 1, records: 9, DLQ: 0, S3 objects: 1"
        elif module == "silver.bronze_sync":
            assert command[command.index("--since-date") + 1] == "2026-09-28"
        elif module == "silver.run":
            assert "--since-date 2026-09-28" in command[-1]
            assert "--max-event-date 2026-09-30" in command[-1]
        return SimpleNamespace(returncode=0, stdout=stdout, stderr="")

    monkeypatch.setattr(run_live.subprocess, "run", fake_subprocess_run)

    assert run_live.main(
        ["--catch-up-to", "2026-09-30", "--seconds-per-day", "0"]
    ) == 0

    assert modules == [
        "simulator.run_history",
        "ingestion.replay",
        "ingestion.consumer",
        "silver.bronze_sync",
        "silver.run",
        "gold.run",
        "churn_model.train",
        "tower_alerts.run",
        "tower_ml.train",
        "ui.customer_tables",
        "tower_tables.run",
    ]
    state = json.loads(
        (tmp_path / "data" / "live" / "run_state.json").read_text(
            encoding="utf-8"
        )
    )
    assert state["status"] == "complete"
    assert state["mode"] == "catch_up"
    assert state["catch_up_from"] == "2026-09-28"
    assert state["catch_up_to"] == "2026-09-30"
    assert state["since_date"] == "2026-09-28"
    assert state["as_of_date"] == "2026-09-30"
    with (tmp_path / "data" / "live" / "metrics.jsonl").open(
        encoding="utf-8"
    ) as metrics_file:
        assert [json.loads(line)["stage"] for line in metrics_file] == list(
            run_live.STAGES
        )


def test_cycle_latency_uses_simulator_and_ui_wall_clock_timestamps(
    tmp_path, monkeypatch
):
    fixed_times = iter(
        datetime(2026, 9, 28, 12, 0, second, tzinfo=timezone.utc)
        for second in (0, 10, 20, 30)
    )

    class FixedDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return next(fixed_times).astimezone(tz)

    monkeypatch.setattr(run_live, "datetime", FixedDateTime)
    monkeypatch.setattr(run_live, "_state_index", lambda _root: 720)
    monkeypatch.setattr(run_live, "_run_command", lambda *_args: "")
    ui_dir = tmp_path / "data" / "ui"
    ui_dir.mkdir(parents=True)
    raw_dir = tmp_path / "data" / "raw"
    raw_dir.mkdir(parents=True)
    for topic in run_live.TOPICS:
        (raw_dir / f"{topic}.jsonl").touch()
    for filename in run_live.REQUIRED_UI_FILES:
        (ui_dir / filename).touch()
    skipped = set(run_live.STAGES) - {"simulator", "ui_data"}

    run_live._execute_cycle(
        project_root=tmp_path,
        cycle=1,
        config={
            "start_date": "2026-04-01",
            "history_days": 180,
        },
        seconds_per_day=600,
        skip_stages=skipped,
        state_path=tmp_path / "data" / "live" / "run_state.json",
        metrics_path=tmp_path / "data" / "live" / "metrics.jsonl",
    )

    with (tmp_path / "data" / "live" / "metrics.jsonl").open(
        encoding="utf-8"
    ) as metrics_file:
        records = [json.loads(line) for line in metrics_file]
    simulator_record = next(
        record for record in records if record["stage"] == "simulator"
    )
    ui_record = next(record for record in records if record["stage"] == "ui_data")
    assert simulator_record["intentional_wait_seconds"] == 600
    assert simulator_record["simulator_generation_seconds"] == 0
    assert ui_record["latency_seconds"] == 20
    assert ui_record["total_cycle_seconds"] == 30
    assert ui_record["simulator_started_at"].endswith("12:00:00+00:00")
    assert ui_record["simulator_ended_at"].endswith("12:00:10+00:00")
    assert ui_record["ui_data_ended_at"].endswith("12:00:30+00:00")
    assert ui_record["events_per_sec"] is None


def test_demo_backup_guard_prevents_starting_live_run(tmp_path, monkeypatch, capsys):
    (tmp_path / "data" / "ui" / "_demo_backup").mkdir(parents=True)
    monkeypatch.setattr(run_live, "ROOT", tmp_path)
    monkeypatch.setattr(
        run_live,
        "load_config",
        lambda: pytest.fail("demo guard should run before config loading"),
    )
    monkeypatch.setattr(
        run_live.subprocess,
        "run",
        lambda *args, **kwargs: pytest.fail("demo guard invoked a command"),
    )

    assert run_live.main([]) == 2
    assert "Live run refused" in capsys.readouterr().err


def test_preflight_reports_missing_model_artifacts_before_any_cycle(tmp_path):
    with pytest.raises(run_live.StageError, match="BLOCKER"):
        run_live._validate_preflight(tmp_path, set())


def _run_replay_consumer_cycle(tmp_path, monkeypatch, consumer_records):
    summaries = {
        "replay": "Total: sent 5, DLQ 0, skipped 0",
        "consumer": (
            "Batches: 1, records: "
            f"{consumer_records}, DLQ: 0, S3 objects: 1"
        ),
    }
    monkeypatch.setattr(
        run_live,
        "_run_command",
        lambda stage, _command: summaries[stage],
    )
    run_live._execute_cycle(
        project_root=tmp_path,
        cycle=1,
        config={},
        seconds_per_day=600,
        skip_stages=set(run_live.STAGES[3:]),
        state_path=tmp_path / "data" / "live" / "run_state.json",
        metrics_path=tmp_path / "data" / "live" / "metrics.jsonl",
        pending={
            "status": "running",
            "target_index": 724,
            "as_of_date": "2026-09-28",
            "next_stage": 1,
            "events_count": 5,
        },
    )
    with (tmp_path / "data" / "live" / "metrics.jsonl").open(
        encoding="utf-8"
    ) as metrics_file:
        return [json.loads(line) for line in metrics_file]


def test_consumer_zero_records_after_replay_raises_stage_error(
    tmp_path, monkeypatch
):
    summaries = {
        "replay": "Total: sent 5, DLQ 0, skipped 0",
        "consumer": "Batches: 0, records: 0, DLQ: 0, S3 objects: 0",
    }
    monkeypatch.setattr(
        run_live,
        "_run_command",
        lambda stage, _command: summaries[stage],
    )

    with pytest.raises(
        run_live.StageError,
        match="consumer wrote 0 records but replay sent 5",
    ):
        run_live._execute_cycle(
            project_root=tmp_path,
            cycle=1,
            config={},
            seconds_per_day=600,
            skip_stages=set(run_live.STAGES[3:]),
            state_path=tmp_path / "data" / "live" / "run_state.json",
            metrics_path=tmp_path / "data" / "live" / "metrics.jsonl",
            pending={
                "status": "running",
                "target_index": 724,
                "as_of_date": "2026-09-28",
                "next_stage": 1,
                "events_count": 5,
            },
        )
    with (tmp_path / "data" / "live" / "metrics.jsonl").open(
        encoding="utf-8"
    ) as metrics_file:
        records = [json.loads(line) for line in metrics_file]
    assert [record["events_count"] for record in records] == [5, 0]


def test_consumer_records_are_written_to_metrics_and_cycle_continues(
    tmp_path, monkeypatch
):
    records = _run_replay_consumer_cycle(tmp_path, monkeypatch, 5)

    assert [record["events_count"] for record in records] == [5, 5]
    assert [record["stage"] for record in records] == ["replay", "consumer"]


def test_atomic_parquet_replaces_complete_file_and_cleans_temp(tmp_path):
    pytest.importorskip("pyarrow")
    target = tmp_path / "scores.parquet"
    write_parquet_atomic(pd.DataFrame({"score": [0.1]}), target, index=False)
    write_parquet_atomic(pd.DataFrame({"score": [0.9]}), target, index=False)

    assert pd.read_parquet(target)["score"].tolist() == [0.9]
    assert list(tmp_path.glob("*.tmp")) == []


def test_atomic_parquet_failure_preserves_previous_file(tmp_path):
    pytest.importorskip("pyarrow")
    target = tmp_path / "scores.parquet"
    write_parquet_atomic(pd.DataFrame({"score": [0.1]}), target, index=False)

    class BrokenFrame:
        def to_parquet(self, path, **_kwargs):
            Path(path).write_bytes(b"incomplete")
            raise RuntimeError("write interrupted")

    with pytest.raises(RuntimeError, match="write interrupted"):
        write_parquet_atomic(BrokenFrame(), target)

    assert pd.read_parquet(target)["score"].tolist() == [0.1]
    assert list(tmp_path.glob("*.tmp")) == []
