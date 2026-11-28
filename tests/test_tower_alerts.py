from __future__ import annotations

import pandas as pd
import pytest

from tower_alerts.rules import evaluate_alerts, evaluate_backtest

PKT = "Asia/Karachi"


def _ts(day: str, hour: int, minute: int = 0) -> pd.Timestamp:
    return pd.Timestamp(f"{day} {hour:02d}:{minute:02d}", tz=PKT)


def _inputs(readings, outage_rows=None, tower_rows=None):
    metrics = pd.DataFrame(
        [
            {
                "tower_id": item.get("tower_id", "T1"),
                "event_time": item["time"],
                "event_date": item["time"].date(),
                "health": item.get("health", "HEALTHY"),
                "signal_dbm": item.get("signal_dbm", -90.0),
                "load": item.get("load", 0.5),
                "active_users": item.get("active_users", 10),
            }
            for item in readings
        ]
    )
    outages = pd.DataFrame(
        outage_rows or [],
        columns=["outage_id", "tower_id", "start_time", "end_time"],
    )
    towers = pd.DataFrame(
        tower_rows
        or [
            {
                "tower_id": "T1",
                "city": "Karachi",
                "zone": "South",
                "lat": 24.87,
                "lon": 67.02,
            }
        ]
    )
    teams = pd.DataFrame(
        [
            {"team_id": "FT-NEAR", "city": "Karachi", "base_lat": 24.871, "base_lon": 67.021},
            {"team_id": "FT-FAR", "city": "Karachi", "base_lat": 24.95, "base_lon": 67.10},
            {"team_id": "FT-OTHER", "city": "Lahore", "base_lat": 31.5, "base_lon": 74.3},
        ]
    )
    return metrics, outages, towers, teams


@pytest.mark.parametrize(
    ("reading", "outage_rows", "expected_reason"),
    [
        ({"signal_dbm": -106.0}, None, "signal_below_critical_threshold"),
        ({"health": "DOWN"}, None, "health_down"),
        (
            {},
            [("O1", "T1", _ts("2026-04-01", 12), _ts("2026-04-01", 13))],
            "active_outage",
        ),
    ],
)
def test_each_high_rule(reading, outage_rows, expected_reason):
    metrics, outages, towers, teams = _inputs(
        [
            {"time": _ts("2026-04-01", 10), **reading},
            {"time": _ts("2026-04-01", 23)},
        ],
        outage_rows,
    )
    history, current = evaluate_alerts(metrics, outages, towers, teams)
    assert history.iloc[0]["severity"] == "HIGH"
    assert expected_reason in history.iloc[0]["reason"]
    assert current.iloc[0]["status"] == "OPEN"
    assert current.iloc[0]["team_id"] == "FT-NEAR"


def test_medium_degraded_duration_rule():
    metrics, outages, towers, teams = _inputs(
        [
            {"time": _ts("2026-04-01", 0), "health": "DEGRADED"},
            {"time": _ts("2026-04-01", 6), "health": "HEALTHY"},
            {"time": _ts("2026-04-01", 23)},
        ]
    )
    history, _ = evaluate_alerts(metrics, outages, towers, teams)
    assert history.iloc[0]["severity"] == "MEDIUM"
    assert "degraded_6h_in_24h" in history.iloc[0]["reason"]


def test_medium_three_day_signal_drop_rule():
    metrics, outages, towers, teams = _inputs(
        [
            {"time": _ts("2026-03-29", 23), "signal_dbm": -90.0},
            {"time": _ts("2026-04-01", 23), "signal_dbm": -96.0},
        ]
    )
    history, _ = evaluate_alerts(metrics, outages, towers, teams)
    assert history.iloc[-1]["severity"] == "MEDIUM"
    assert "signal_drop_6db_in_3d" in history.iloc[-1]["reason"]


def test_medium_high_load_duration_rule():
    metrics, outages, towers, teams = _inputs(
        [
            {"time": _ts("2026-04-01", 0), "load": 1.1},
            {"time": _ts("2026-04-01", 3), "load": 0.5},
            {"time": _ts("2026-04-01", 23), "load": 0.5},
        ]
    )
    history, _ = evaluate_alerts(metrics, outages, towers, teams)
    assert history.iloc[0]["severity"] == "MEDIUM"
    assert "load_above_1_for_3h" in history.iloc[0]["reason"]


def test_low_rule_counts_separate_degraded_episodes():
    metrics, outages, towers, teams = _inputs(
        [
            {"time": _ts("2026-04-01", 0), "health": "DEGRADED"},
            {"time": _ts("2026-04-01", 0, 30), "health": "HEALTHY"},
            {"time": _ts("2026-04-01", 1), "health": "CRITICAL"},
            {"time": _ts("2026-04-01", 1, 30), "health": "HEALTHY"},
            {"time": _ts("2026-04-01", 23)},
        ]
    )
    history, _ = evaluate_alerts(metrics, outages, towers, teams)
    assert history.iloc[0]["severity"] == "LOW"
    assert history.iloc[0]["reason"] == "two_degraded_episodes_in_7d"


def test_severity_precedes_active_users_in_current_alert_order():
    readings = [
        {"tower_id": "T1", "time": _ts("2026-04-01", 0), "signal_dbm": -110, "active_users": 5},
        {"tower_id": "T1", "time": _ts("2026-04-01", 23), "active_users": 5},
        {"tower_id": "T2", "time": _ts("2026-04-01", 0), "health": "DEGRADED", "active_users": 100},
        {"tower_id": "T2", "time": _ts("2026-04-01", 6), "health": "HEALTHY", "active_users": 100},
        {"tower_id": "T2", "time": _ts("2026-04-01", 23), "active_users": 100},
    ]
    towers = [
        {"tower_id": "T1", "city": "Karachi", "zone": "South", "lat": 24.87, "lon": 67.02},
        {"tower_id": "T2", "city": "Karachi", "zone": "South", "lat": 24.87, "lon": 67.02},
    ]
    metrics, outages, tower_rows, teams = _inputs(readings, tower_rows=towers)
    _, current = evaluate_alerts(metrics, outages, tower_rows, teams)
    assert list(current["tower_id"]) == ["T1", "T2"]
    assert list(current["severity"]) == ["HIGH", "MEDIUM"]


def test_backtest_recall_precision_and_severity_counts():
    history = pd.DataFrame(
        [
            {"tower_id": "T1", "event_date": pd.Timestamp("2026-04-01").date(), "severity": "MEDIUM"},
            {"tower_id": "T2", "event_date": pd.Timestamp("2026-04-01").date(), "severity": "LOW"},
        ]
    )
    outages = pd.DataFrame(
        [
            ("O1", "T1", _ts("2026-04-02", 12), _ts("2026-04-02", 14)),
        ],
        columns=["outage_id", "tower_id", "start_time", "end_time"],
    )
    result = evaluate_backtest(history, outages)
    assert result["backtest"]["recall"] == 1.0
    assert result["backtest"]["precision"] == 0.5
    assert result["severity_counts"] == {"HIGH": 0, "MEDIUM": 1, "LOW": 1}


def test_backtest_warning_recall_lead_time_and_cause():
    history = pd.DataFrame(
        [
            {
                "tower_id": "T1",
                "event_date": pd.Timestamp("2026-04-01").date(),
                "severity": "MEDIUM",
                "reason": "degraded_6h_in_24h",
            },
            {
                "tower_id": "T1",
                "event_date": pd.Timestamp("2026-04-01").date(),
                "severity": "HIGH",
                "reason": "active_outage",
            },
        ]
    )
    outages = pd.DataFrame(
        [
            ("O1", "T1", _ts("2026-04-02", 12), _ts("2026-04-02", 14), "power_cut"),
        ],
        columns=["outage_id", "tower_id", "start_time", "end_time", "cause"],
    )

    backtest = evaluate_backtest(history, outages)["backtest"]

    assert backtest["recall"] == 1.0
    assert backtest["recall_warning_only"] == 1.0
    assert backtest["repeat_outage_alerts_excluded"] == 1
    assert backtest["lead_median_hours"] == 12.0
    assert backtest["lead_mean_hours"] == 12.0
    assert backtest["lead_share_ge_6h"] == 1.0
    assert backtest["recall_medium_only"] == 1.0
    assert backtest["recall_by_cause"]["power_cut"] == {
        "outages": 1,
        "caught": 1,
        "recall": 1.0,
    }
    assert backtest["missed_outages_count"] == 0


def test_backtest_episode_merge_and_precision():
    history = pd.DataFrame(
        [
            {
                "tower_id": "T1",
                "event_date": pd.Timestamp("2026-04-01").date(),
                "severity": "MEDIUM",
                "reason": "degraded_6h_in_24h",
            },
            {
                "tower_id": "T1",
                "event_date": pd.Timestamp("2026-04-02").date(),
                "severity": "MEDIUM",
                "reason": "load_above_1_for_3h",
            },
        ]
    )
    outages = pd.DataFrame(
        [
            ("O1", "T1", _ts("2026-04-03", 12), _ts("2026-04-03", 14), "hardware"),
        ],
        columns=["outage_id", "tower_id", "start_time", "end_time", "cause"],
    )

    backtest = evaluate_backtest(history, outages)["backtest"]

    assert backtest["episode_count"] == 1
    assert backtest["episode_precision"] == 1.0
    assert backtest["precision"] == 1.0


def test_backtest_episode_split_when_gap_exceeds_one_day():
    history = pd.DataFrame(
        [
            {
                "tower_id": "T1",
                "event_date": pd.Timestamp("2026-04-01").date(),
                "severity": "MEDIUM",
                "reason": "degraded_6h_in_24h",
            },
            {
                "tower_id": "T1",
                "event_date": pd.Timestamp("2026-04-03").date(),
                "severity": "MEDIUM",
                "reason": "degraded_6h_in_24h",
            },
        ]
    )
    outages = pd.DataFrame(
        [],
        columns=["outage_id", "tower_id", "start_time", "end_time", "cause"],
    )

    backtest = evaluate_backtest(history, outages)["backtest"]
    assert backtest["episode_count"] == 2
