from __future__ import annotations

import json

import pandas as pd
import pytest
from sqlalchemy import select

from backend.db import create_database_engine, create_session_factory
from backend.models import AlertAudit, AlertState, Base
from backend.settings import Settings
from demo.cleanup import cleanup
from demo.tower_down import tower_down


def _write(frame: pd.DataFrame, path) -> None:
    frame.to_parquet(path, index=False)


def _write_silver_dimensions(data_dir, teams: pd.DataFrame) -> None:
    silver_dir = data_dir.parent / "silver"
    tower_dir = silver_dir / "dim_tower"
    team_dir = silver_dir / "dim_field_team"
    tower_dir.mkdir(parents=True)
    team_dir.mkdir(parents=True)
    _write(
        pd.DataFrame(
            [["T02011", "North", 24.86, 67.01]],
            columns=["tower_id", "city", "lat", "lon"],
        ),
        tower_dir / "part-0.parquet",
    )
    _write(teams, team_dir / "part-0.parquet")


def _make_data(data_dir) -> dict[str, pd.DataFrame]:
    data_dir.mkdir()
    frames = {
        "tower_status": pd.DataFrame(
            [
                ["T02011", pd.Timestamp("2026-10-12"), "WORKING", "HEALTHY", 30.0, 0.5, 50.0, "FT01", "North", "Z1"],
                ["T02012", pd.Timestamp("2026-10-12"), "WORKING", "HEALTHY", 28.0, 0.4, 40.0, "FT02", "South", "Z2"],
            ],
            columns=["tower_id", "as_of_date", "status", "health", "signal_dbm", "load", "active_users", "team_id", "city", "zone"],
        ),
        "tower_alerts_combined": pd.DataFrame(
            [
                ["T02011", None, 0.0, None, None, None],
                ["T02012", "LOW", 0.1, "LOW", "combined", "FT02"],
            ],
            columns=["tower_id", "severity_a", "risk_score_b", "final_severity", "source", "team_id"],
        ),
        "tower_alert_report": pd.DataFrame(
            [["T02012", pd.Timestamp("2026-10-12"), 1.0, 1.0, 0.4, 2.0, 0.0, 10, "FT02", "South", "Existing"]],
            columns=["tower_id", "as_of_date", "signal_min", "signal_avg", "load_max", "dropped_calls", "outage_hours", "affected_customers_24h", "team_id", "team_city", "reason"],
        ),
        "tower_alert_impact": pd.DataFrame(
            [["T02012", pd.Timestamp("2026-10-12"), "C2", "retail", 0.2, "LOW", 1.0]],
            columns=["tower_id", "as_of_date", "customer_id", "segment", "churn_probability", "risk_band", "dropped_calls_24h"],
        ),
        "tower_profile": pd.DataFrame(
            [["T02011", pd.Timestamp("2026-10-12"), 500, 60, 100, 1]],
            columns=["tower_id", "as_of_date", "capacity_users", "home_customers", "served_customers_30d", "roaming_in_30d"],
        ),
        "tower_profile_daily": pd.DataFrame(
            [["T02011", pd.Timestamp("2026-10-12"), pd.Timestamp("2026-10-12"), 40.0, -90.0, "HEALTHY", 3.0, 1.0]],
            columns=["tower_id", "as_of_date", "event_date", "active_users", "avg_signal", "worst_health", "dropped_calls", "outage_hours"],
        ),
        "customer_tower_serving": pd.DataFrame(
            [["C1", "T02011", 5, 0.8], ["C2", "T02012", 3, 0.5]],
            columns=["customer_id", "tower_id", "bands_served_30d", "share"],
        ),
        "customer_overview": pd.DataFrame(
            [["C1", "retail", 0.9, "HIGH"], ["C2", "business", 0.2, "LOW"]],
            columns=["customer_id", "segment", "churn_probability", "risk_band"],
        ),
    }
    for name in (
        "tower_status",
        "tower_alerts_combined",
        "tower_alert_report",
        "tower_alert_impact",
        "tower_profile",
        "tower_profile_daily",
        "customer_tower_serving",
        "customer_overview",
    ):
        _write(frames[name], data_dir / f"{name}.parquet")
    return frames


def test_tower_down_then_cleanup_restores_original_rows_and_keeps_first_backup(tmp_path, monkeypatch):
    data_dir = tmp_path / "ui"
    original = _make_data(data_dir)
    db_path = tmp_path / "alerts.sqlite"
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{db_path.as_posix()}")
    monkeypatch.setenv("JWT_SECRET", "test-demo-secret-long-enough-for-32-bytes")
    monkeypatch.delenv("INVITE_CODE_RT", raising=False)
    monkeypatch.delenv("INVITE_CODE_MG", raising=False)

    alert_id = tower_down("T02011", data_dir=data_dir)
    status = pd.read_parquet(data_dir / "tower_status.parquet")
    alerts = pd.read_parquet(data_dir / "tower_alerts_combined.parquet")
    assert status.loc[status.tower_id.eq("T02011"), "status"].item() == "DOWN"
    assert alerts.loc[alerts.tower_id.eq("T02011"), "final_severity"].item() == "HIGH"
    assert alerts.loc[alerts.tower_id.eq("T02011"), "team_id"].item() == "FT01"
    assert alert_id == "T02011:2026-10-12"

    impact = pd.read_parquet(data_dir / "tower_alert_impact.parquet")
    assert impact.loc[impact.tower_id.eq("T02011"), "customer_id"].tolist() == ["C1"]
    assert pd.read_parquet(data_dir / "tower_alert_report.parquet").loc[
        lambda frame: frame.tower_id.eq("T02011"), "affected_customers_24h"
    ].item() == 10

    backup = data_dir / "_demo_backup" / "tower_status.parquet"
    original_backup_bytes = backup.read_bytes()
    state = json.loads((data_dir / "_demo_backup" / "demo_state.json").read_text(encoding="utf-8"))
    assert state["alert_id"] == alert_id
    assert state["tower_id"] == "T02011"

    tower_down("T02011", data_dir=data_dir)
    assert backup.read_bytes() == original_backup_bytes

    settings = Settings(
        _env_file=None,
        DATABASE_URL=f"sqlite:///{db_path.as_posix()}",
        JWT_SECRET="test-demo-secret-long-enough-for-32-bytes",
    )
    engine = create_database_engine(settings)
    Base.metadata.create_all(engine)
    session_factory = create_session_factory(engine)
    with session_factory() as session:
        session.add(AlertState(alert_id=alert_id, status="RESOLVED"))
        session.add(
            AlertAudit(
                alert_id=alert_id,
                from_status="OPEN",
                to_status="RESOLVED",
                by_team_id="FT01",
            )
        )
        session.commit()
    engine.dispose()

    cleanup(data_dir)
    for name, frame in original.items():
        restored = pd.read_parquet(data_dir / f"{name}.parquet")
        pd.testing.assert_frame_equal(restored, frame, check_dtype=True)
    assert not (data_dir / "_demo_backup").exists()

    engine = create_database_engine(settings)
    with create_session_factory(engine)() as session:
        assert session.scalars(select(AlertState).where(AlertState.alert_id == alert_id)).all() == []
        assert session.scalars(select(AlertAudit).where(AlertAudit.alert_id == alert_id)).all() == []
    engine.dispose()
    cleanup(data_dir)


def test_auto_selection_skips_existing_alert(tmp_path):
    data_dir = tmp_path / "ui"
    _make_data(data_dir)
    tower_down(data_dir=data_dir)
    state = json.loads((data_dir / "_demo_backup" / "demo_state.json").read_text(encoding="utf-8"))
    assert state["tower_id"] == "T02011"


def test_missing_status_team_uses_nearest_same_city_team(tmp_path, capsys):
    data_dir = tmp_path / "ui"
    frames = _make_data(data_dir)
    frames["tower_status"].loc[0, "team_id"] = float("nan")
    _write(frames["tower_status"], data_dir / "tower_status.parquet")
    _write_silver_dimensions(
        data_dir,
        pd.DataFrame(
            [
                ["FT-FAR", "North", 24.95, 67.10],
                ["FT-NEAR", "North", 24.861, 67.011],
                ["FT-OTHER", "South", 24.86, 67.01],
            ],
            columns=["team_id", "city", "base_lat", "base_lon"],
        ),
    )

    tower_down("T02011", data_dir=data_dir)

    status = pd.read_parquet(data_dir / "tower_status.parquet")
    alerts = pd.read_parquet(data_dir / "tower_alerts_combined.parquet")
    report = pd.read_parquet(data_dir / "tower_alert_report.parquet")
    assert status.loc[status.tower_id.eq("T02011"), "team_id"].item() == "FT-NEAR"
    assert alerts.loc[alerts.tower_id.eq("T02011"), "team_id"].item() == "FT-NEAR"
    assert report.loc[report.tower_id.eq("T02011"), "team_id"].item() == "FT-NEAR"
    assert "Team ID: FT-NEAR" in capsys.readouterr().out


def test_explicit_team_overrides_status_team(tmp_path, capsys):
    data_dir = tmp_path / "ui"
    _make_data(data_dir)
    _write_silver_dimensions(
        data_dir,
        pd.DataFrame(
            [["FT-SELECTED", "North", 24.86, 67.01]],
            columns=["team_id", "city", "base_lat", "base_lon"],
        ),
    )

    tower_down("T02011", data_dir=data_dir, team_id="FT-SELECTED")

    status = pd.read_parquet(data_dir / "tower_status.parquet")
    alerts = pd.read_parquet(data_dir / "tower_alerts_combined.parquet")
    report = pd.read_parquet(data_dir / "tower_alert_report.parquet")
    assert status.loc[status.tower_id.eq("T02011"), "team_id"].item() == "FT-SELECTED"
    assert alerts.loc[alerts.tower_id.eq("T02011"), "team_id"].item() == "FT-SELECTED"
    assert report.loc[report.tower_id.eq("T02011"), "team_id"].item() == "FT-SELECTED"
    assert "Team ID: FT-SELECTED" in capsys.readouterr().out


def test_missing_team_fails_without_modifying_files(tmp_path, capsys):
    data_dir = tmp_path / "ui"
    frames = _make_data(data_dir)
    frames["tower_status"].loc[0, "team_id"] = None
    _write(frames["tower_status"], data_dir / "tower_status.parquet")
    originals = {
        name: (data_dir / f"{name}.parquet").read_bytes()
        for name in ("tower_status", "tower_alerts_combined", "tower_alert_report")
    }

    with pytest.raises(ValueError, match="No field team found for this tower"):
        tower_down("T02011", data_dir=data_dir)

    assert capsys.readouterr().out.strip() == "No field team found for this tower"
    assert not (data_dir / "_demo_backup").exists()
    assert {
        name: (data_dir / f"{name}.parquet").read_bytes()
        for name in originals
    } == originals


def test_parquet_directory_is_restored_and_cleanup_without_db_tables_is_safe(tmp_path, monkeypatch):
    data_dir = tmp_path / "ui"
    original = _make_data(data_dir)["tower_status"]
    status_path = data_dir / "tower_status.parquet"
    status_path.unlink()
    status_path.mkdir()
    _write(original, status_path / "part-0.parquet")
    monkeypatch.setenv("DATABASE_URL", f"sqlite:///{(tmp_path / 'empty.sqlite').as_posix()}")
    monkeypatch.setenv("JWT_SECRET", "test-demo-secret-long-enough-for-32-bytes")

    tower_down("T02011", data_dir=data_dir)
    assert status_path.is_dir()
    assert pd.read_parquet(status_path).loc[
        lambda frame: frame.tower_id.eq("T02011"), "status"
    ].item() == "DOWN"

    cleanup(data_dir)
    assert status_path.is_dir()
    pd.testing.assert_frame_equal(pd.read_parquet(status_path), original)
