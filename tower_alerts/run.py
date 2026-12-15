from __future__ import annotations

import json
from pathlib import Path
import argparse
from datetime import date

import pandas as pd

from live.atomic import write_parquet_atomic
from live.io import read_silver_parquet
from tower_alerts.rules import evaluate_alerts, evaluate_backtest

SILVER_DIR = Path("data/silver")
UI_DIR = Path("data/ui")


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Build tower alerts")
    parser.add_argument("--as-of-date")
    parser.add_argument(
        "--score-only",
        action="store_true",
        help="Build live alert outputs without overwriting training evaluation",
    )
    args = parser.parse_args(argv)
    as_of_date = date.fromisoformat(args.as_of_date) if args.as_of_date else None
    metrics = read_silver_parquet(
        SILVER_DIR,
        "fact_tower_metrics",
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
    outages = read_silver_parquet(
        SILVER_DIR,
        "outages",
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

    if as_of_date is not None:
        metrics["event_date"] = pd.to_datetime(metrics["event_date"]).dt.date
        metrics = metrics.loc[metrics["event_date"] <= as_of_date]
        outages["start_time"] = pd.to_datetime(outages["start_time"])
        outages = outages.loc[
            outages["start_time"].dt.date <= as_of_date
        ]
    history, current = evaluate_alerts(metrics, outages, towers, teams)
    evaluation = None if args.score_only else evaluate_backtest(history, outages)
    UI_DIR.mkdir(parents=True, exist_ok=True)
    write_parquet_atomic(current, UI_DIR / "tower_risk.parquet", index=False)
    write_parquet_atomic(
        history,
        UI_DIR / "tower_alerts_history.parquet",
        index=False,
    )
    if evaluation is not None:
        (UI_DIR / "tower_alert_eval.json").write_text(
            json.dumps(evaluation, indent=2),
            encoding="utf-8",
        )
    print(f"Current alerts: {len(current)}")
    print(f"Alert history: {len(history)}")
    if evaluation is not None:
        print(f"Evaluation: {UI_DIR / 'tower_alert_eval.json'}")


if __name__ == "__main__":
    main()
