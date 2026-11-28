from __future__ import annotations

import json
from pathlib import Path

import pandas as pd

from tower_alerts.rules import evaluate_alerts, evaluate_backtest

SILVER_DIR = Path("data/silver")
UI_DIR = Path("data/ui")


def main() -> None:
    metrics = pd.read_parquet(
        SILVER_DIR / "fact_tower_metrics",
        columns=[
            "tower_id",
            "event_date",
            "event_time",
            "health",
            "signal_dbm",
            "load",
            "active_users",
        ],
    )
    outages = pd.read_parquet(
        SILVER_DIR / "outages",
        columns=["outage_id", "tower_id", "start_time", "end_time", "cause"],
    )
    towers = pd.read_parquet(
        SILVER_DIR / "dim_tower",
        columns=["tower_id", "city", "zone", "lat", "lon"],
    )
    teams = pd.read_parquet(
        SILVER_DIR / "dim_field_team",
        columns=["team_id", "city", "base_lat", "base_lon"],
    )

    history, current = evaluate_alerts(metrics, outages, towers, teams)
    evaluation = evaluate_backtest(history, outages)
    UI_DIR.mkdir(parents=True, exist_ok=True)
    current.to_parquet(UI_DIR / "tower_risk.parquet", index=False)
    history.to_parquet(UI_DIR / "tower_alerts_history.parquet", index=False)
    (UI_DIR / "tower_alert_eval.json").write_text(
        json.dumps(evaluation, indent=2),
        encoding="utf-8",
    )
    print(f"Current alerts: {len(current)}")
    print(f"Alert history: {len(history)}")
    print(f"Evaluation: {UI_DIR / 'tower_alert_eval.json'}")


if __name__ == "__main__":
    main()
