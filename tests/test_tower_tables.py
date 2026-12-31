from __future__ import annotations

import pandas as pd

from tower_tables.run import (
    build_tower_alert_impact,
    build_tower_performance,
    build_tower_profile,
    build_tower_status,
)


AS_OF = pd.Timestamp("2026-04-30")


def test_tower_status_uses_outage_before_alert_status():
    towers = pd.DataFrame(
        [
            {
                "tower_id": "T1",
                "city": "Karachi",
                "zone": "South",
                "lat": 24.86,
                "lon": 67.01,
            },
            {
                "tower_id": "T2",
                "city": "Lahore",
                "zone": "North",
                "lat": 31.52,
                "lon": 74.36,
            },
        ]
    )
    teams = pd.DataFrame(
        [
            {"team_id": "FT-KHI", "city": "Karachi", "base_lat": 24.86, "base_lon": 67.01},
            {"team_id": "FT-LHR", "city": "Lahore", "base_lat": 31.52, "base_lon": 74.36},
        ]
    )
    metrics = pd.DataFrame(
        [
            {
                "tower_id": "T1",
                "event_date": AS_OF,
                "health": "HEALTHY",
                "signal_dbm": -90,
                "load": 0.5,
                "active_users": 100,
            },
        ]
    )
    outages = pd.DataFrame(
        [
            {
                "tower_id": "T1",
                "start_time": pd.Timestamp("2026-04-29 12:00"),
                "end_time": pd.NaT,
            },
        ]
    )
    risk = pd.DataFrame(
        [
            {
                "tower_id": "T2",
                "severity": "HIGH",
                "team_id": "FT-1",
            },
        ]
    )
    history = pd.DataFrame(
        [
            {"tower_id": "T1", "event_date": pd.Timestamp("2026-04-28")},
            {"tower_id": "T2", "event_date": pd.Timestamp("2026-04-30")},
        ]
    )

    status = build_tower_status(
        towers, metrics, outages, risk, history, AS_OF, teams
    ).set_index("tower_id")

    assert status.loc["T1", "status"] == "DOWN"
    assert status.loc["T2", "status"] == "ALERT_HIGH"
    assert status.loc["T2", "last_alert_date"] == AS_OF
    assert status.loc["T1", "team_id"] == "FT-KHI"
    assert status.loc["T2", "team_id"] == "FT-LHR"
    assert status["team_id"].notna().all()


def test_tower_performance_ranks_and_tiers():
    towers = pd.DataFrame({"tower_id": ["T1", "T2", "T3", "T4", "T5"]})
    metrics = pd.DataFrame(
        [
            {
                "tower_id": tower,
                "event_date": AS_OF,
                "health": "HEALTHY",
                "load": load,
                "dropped_calls": 0,
            }
            for tower, load in zip(
                ["T1", "T2", "T3", "T4", "T5"],
                [0.5, 0.6, 0.7, 0.8, 0.9],
            )
        ]
    )
    outages = pd.DataFrame(
        [
            {"tower_id": "T5", "start_time": pd.Timestamp("2026-04-30 00:00"), "end_time": pd.Timestamp("2026-04-30 12:00")},
        ]
    )
    usage = pd.DataFrame(
        [
            {"tower_id": tower, "dropped_calls": 0}
            for tower in ["T1", "T2", "T3", "T4", "T5"]
        ]
    )
    history = pd.DataFrame(
        [
            {"tower_id": "T5", "event_date": AS_OF, "severity": "HIGH"},
        ]
    )

    performance = build_tower_performance(
        towers, metrics, outages, usage, history, AS_OF
    )

    assert performance.set_index("tower_id").loc["T1", "rank"] == 1
    assert performance.loc[performance["tower_id"] == "T1", "tier"].iloc[0] == "Best"
    assert performance.loc[performance["tower_id"] == "T5", "tier"].iloc[0] == "Needs attention"


def test_tower_profile_counts_home_served_and_roaming():
    towers = pd.DataFrame(
        [{"tower_id": "T1", "capacity_users": 100}]
    )
    customers = pd.DataFrame(
        [
            {"customer_id": "C1", "home_tower_id": "T1", "segment": "prepaid"},
            {"customer_id": "C2", "home_tower_id": "T2", "segment": "postpaid"},
        ]
    )
    usage = pd.DataFrame(
        [
            {"customer_id": "C1", "tower_id": "T1", "event_date": AS_OF},
            {"customer_id": "C2", "tower_id": "T1", "event_date": AS_OF},
        ]
    )
    metrics = pd.DataFrame(
        [
            {
                "tower_id": "T1",
                "event_date": AS_OF,
                "event_time": pd.Timestamp("2026-04-30 06:00"),
                "active_users": 80,
                "signal_dbm": -90,
                "health": "HEALTHY",
            },
        ]
    )

    profile = build_tower_profile(
        towers, customers, usage, metrics, AS_OF
    )

    assert profile.iloc[0]["home_customers"] == 1
    assert profile.iloc[0]["served_customers_30d"] == 2
    assert profile.iloc[0]["roaming_in_30d"] == 1
    assert profile.iloc[0]["prepaid_share"] == 1.0
    assert profile.iloc[0]["utilization"] == 0.8


def test_alert_impact_sorts_by_churn_probability():
    risk = pd.DataFrame([{"tower_id": "T1"}])
    usage = pd.DataFrame(
        [
            {"tower_id": "T1", "customer_id": "C1", "event_date": AS_OF, "dropped_calls": 2},
            {"tower_id": "T1", "customer_id": "C2", "event_date": AS_OF, "dropped_calls": 1},
        ]
    )
    customers = pd.DataFrame(
        [
            {"customer_id": "C1", "segment": "prepaid"},
            {"customer_id": "C2", "segment": "postpaid"},
        ]
    )
    scores = pd.DataFrame(
        [
            {"customer_id": "C1", "churn_probability": 0.20, "risk_band": "Low"},
            {"customer_id": "C2", "churn_probability": 0.80, "risk_band": "High"},
        ]
    )

    impact = build_tower_alert_impact(
        risk, usage, customers, scores, AS_OF
    )

    assert impact["customer_id"].tolist() == ["C2", "C1"]
    assert impact["dropped_calls_24h"].tolist() == [1, 2]
