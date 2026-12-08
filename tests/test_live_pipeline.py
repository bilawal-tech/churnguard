from __future__ import annotations

from pathlib import Path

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
    assert "ui.customer_tables --as-of-date 2026-09-28" in output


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
