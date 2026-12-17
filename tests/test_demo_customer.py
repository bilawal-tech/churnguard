from __future__ import annotations

import json
from datetime import date

import pandas as pd
import pytest

from demo.cleanup import cleanup
from demo.customer_silent import customer_silent


def _write(frame: pd.DataFrame, path) -> None:
    frame.to_parquet(path, index=False)


def test_customer_silent_then_cleanup_restores_customer_parquets(tmp_path, capsys):
    data_dir = tmp_path / "ui"
    data_dir.mkdir()
    original = {
        "customer_overview": pd.DataFrame(
            {
                "customer_id": ["C1", "C2"],
                "churn_probability": [0.2, 0.4],
                "risk_band": ["Low", "Medium"],
                "zone": ["GREEN", "AMBER"],
            }
        ),
        "churn_scores": pd.DataFrame(
            {
                "customer_id": ["C1", "C2"],
                "churn_probability": [0.2, 0.4],
                "churn_prob": [0.2, 0.4],
                "risk_band": ["Low", "Medium"],
            }
        ),
        "customer_daily_30d": pd.DataFrame(
            {
                "customer_id": ["C1", "C1", "C1", "C2"],
                "event_date": [
                    date(2026, 9, 24),
                    date(2026, 9, 26),
                    date(2026, 9, 27),
                    date(2026, 9, 27),
                ],
                "data_mb": [12.0, 20.0, 30.0, 5.0],
                "call_min": [1.0, 2.0, 3.0, 4.0],
                "sms": [1.0, 2.0, 3.0, 4.0],
                "spend": [5.0, 6.0, 7.0, 8.0],
                "dropped_calls": [0.0, 1.0, 2.0, 3.0],
                "recharge_amount": [0.0, 50.0, 100.0, 25.0],
            }
        ),
        "customer_journey": pd.DataFrame(
            {"customer_id": ["C1"], "times_suspended": [1]}
        ),
    }
    for name, frame in original.items():
        _write(frame, data_dir / f"{name}.parquet")
    whatif_path = tmp_path / "demo" / "customer_whatif.json"
    whatif_path.parent.mkdir()
    whatif_path.write_text(
        json.dumps(
            {
                "customer_id": "C1",
                "steps": [
                    {
                        "silent_days": 3,
                        "churn_probability": 0.75,
                        "zone": "RED",
                    },
                    {
                        "silent_days": 7,
                        "churn_probability": 0.6,
                        "zone": "AMBER",
                    },
                ],
            }
        ),
        encoding="utf-8",
    )

    customer_silent("C1", 3, data_dir, whatif_path)

    overview = pd.read_parquet(data_dir / "customer_overview.parquet")
    scores = pd.read_parquet(data_dir / "churn_scores.parquet")
    daily = pd.read_parquet(data_dir / "customer_daily_30d.parquet")
    journey = pd.read_parquet(data_dir / "customer_journey.parquet")
    assert overview.loc[0, ["churn_probability", "risk_band", "zone"]].tolist() == [
        0.75,
        "High",
        "RED",
    ]
    assert scores.loc[0, "churn_probability"] == 0.75
    assert scores.loc[0, "churn_prob"] == 0.75
    assert scores.loc[0, "risk_band"] == "High"
    silent_rows = daily.loc[
        daily["customer_id"].eq("C1")
        & daily["event_date"].isin([date(2026, 9, 26), date(2026, 9, 27)])
    ]
    assert silent_rows[
        [
            "data_mb",
            "call_min",
            "sms",
            "spend",
            "dropped_calls",
            "recharge_amount",
        ]
    ].to_numpy().sum() == 0
    assert daily.loc[0, "data_mb"] == 12.0
    pd.testing.assert_frame_equal(
        journey, original["customer_journey"], check_dtype=True
    )
    assert "probability 0.200000 -> 0.750000" in capsys.readouterr().out

    customer_silent("C1", 7, data_dir, whatif_path)
    changed_output = capsys.readouterr().out
    assert "probability 0.200000 -> 0.600000" in changed_output
    assert "zone GREEN -> AMBER" in changed_output
    updated_daily = pd.read_parquet(data_dir / "customer_daily_30d.parquet")
    assert updated_daily.loc[0, "data_mb"] == 0

    state = json.loads(
        (data_dir / "_demo_backup" / "demo_state.json").read_text(encoding="utf-8")
    )
    assert state["customer_id"] == "C1"
    cleanup(data_dir)
    for name, frame in original.items():
        restored = pd.read_parquet(data_dir / f"{name}.parquet")
        pd.testing.assert_frame_equal(restored, frame, check_dtype=True)
    assert not (data_dir / "_demo_backup").exists()


def test_customer_silent_rejects_step_missing_from_whatif(tmp_path):
    data_dir = tmp_path / "ui"
    data_dir.mkdir()
    whatif_path = tmp_path / "customer_whatif.json"
    whatif_path.write_text(
        json.dumps({"customer_id": "C1", "steps": []}), encoding="utf-8"
    )

    with pytest.raises(ValueError, match="step 5 is not present"):
        customer_silent("C1", 5, data_dir, whatif_path)

    assert not (data_dir / "_demo_backup").exists()
