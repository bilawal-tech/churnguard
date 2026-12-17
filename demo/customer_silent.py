from __future__ import annotations

import argparse
import json
from datetime import date, timedelta
from pathlib import Path
from typing import Any

import pandas as pd

from demo.common import (
    ensure_backup,
    read_parquet,
    restore_dtypes,
    write_customer_state,
    write_parquet,
)

CUTOFF_DATE = date(2026, 9, 27)
WHATIF_PATH = Path("data/demo/customer_whatif.json")
RISK_BANDS = {"RED": "High", "AMBER": "Medium", "GREEN": "Low"}
DAILY_MEASURES = (
    "data_mb",
    "call_min",
    "sms",
    "spend",
    "dropped_calls",
    "recharge_amount",
)


def _whatif_result(path: Path, customer_id: str, silent_days: int) -> dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(f"Customer what-if results not found: {path}")
    with path.open(encoding="utf-8") as file:
        result = json.load(file)
    if result.get("customer_id") != customer_id:
        raise ValueError(
            f"What-if results are for customer {result.get('customer_id')}, "
            f"not {customer_id}"
        )
    for step in result.get("steps", []):
        if step.get("silent_days") == silent_days:
            if step.get("zone") not in RISK_BANDS:
                raise ValueError(f"Invalid zone in what-if results: {step.get('zone')}")
            probability = float(step["churn_probability"])
            if not 0 <= probability <= 1:
                raise ValueError("What-if churn_probability must be between 0 and 1")
            return {**step, "churn_probability": probability}
    raise ValueError(
        f"Silent-day step {silent_days} is not present in {path}"
    )


def _customer_row(frame: pd.DataFrame, customer_id: str, name: str) -> Any:
    if "customer_id" not in frame.columns:
        raise ValueError(f"{name} must contain customer_id")
    matches = frame.index[frame["customer_id"].eq(customer_id)]
    if len(matches) != 1:
        raise ValueError(
            f"Expected one row for customer {customer_id} in {name}, found {len(matches)}"
        )
    return matches[0]


def customer_silent(
    customer_id: str,
    silent_days: int,
    data_dir: Path = Path("data/ui"),
    whatif_path: Path | None = None,
) -> None:
    if silent_days < 0:
        raise ValueError("silent days must be non-negative")
    data_dir = Path(data_dir)
    result_path = (
        Path(whatif_path)
        if whatif_path is not None
        else Path.cwd() / WHATIF_PATH
    )
    scenario = _whatif_result(result_path, customer_id, silent_days)
    backup_path = ensure_backup(data_dir, required_files=())

    overview_original = read_parquet(backup_path, "customer_overview.parquet")
    scores_original = read_parquet(backup_path, "churn_scores.parquet")
    daily_original = read_parquet(backup_path, "customer_daily_30d.parquet")
    overview_index = _customer_row(
        overview_original, customer_id, "customer_overview"
    )
    scores_index = _customer_row(scores_original, customer_id, "churn_scores")
    daily = daily_original.copy()
    if "event_date" not in daily.columns:
        raise ValueError("customer_daily_30d must contain event_date")
    missing_measures = set(DAILY_MEASURES).difference(daily.columns)
    if missing_measures:
        raise ValueError(
            f"customer_daily_30d is missing columns: {sorted(missing_measures)}"
        )

    probability = scenario["churn_probability"]
    zone = scenario["zone"]
    risk_band = RISK_BANDS[zone]
    before_probability = float(overview_original.at[overview_index, "churn_probability"])
    before_zone = str(overview_original.at[overview_index, "zone"])

    overview = overview_original.copy()
    overview.loc[overview_index, ["churn_probability", "risk_band", "zone"]] = [
        probability,
        risk_band,
        zone,
    ]
    scores = scores_original.copy()
    score_values = {"churn_probability": probability, "risk_band": risk_band}
    if "churn_prob" in scores.columns:
        score_values["churn_prob"] = probability
    scores.loc[scores_index, list(score_values)] = list(score_values.values())

    event_dates = pd.to_datetime(daily["event_date"], errors="raise").dt.date
    silent_dates = (
        daily["customer_id"].eq(customer_id)
        & event_dates.gt(CUTOFF_DATE - timedelta(days=silent_days))
        & event_dates.le(CUTOFF_DATE)
    )
    daily.loc[silent_dates, list(DAILY_MEASURES)] = 0

    write_parquet(
        restore_dtypes(overview, overview_original),
        data_dir / "customer_overview.parquet",
    )
    write_parquet(
        restore_dtypes(scores, scores_original),
        data_dir / "churn_scores.parquet",
    )
    write_parquet(
        restore_dtypes(daily, daily_original),
        data_dir / "customer_daily_30d.parquet",
    )
    write_customer_state(data_dir, customer_id, silent_days)
    print(
        f"Customer {customer_id}, silent days {silent_days}: "
        f"probability {before_probability:.6f} -> {probability:.6f}; "
        f"zone {before_zone} -> {zone}"
    )


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Apply a reversible customer usage-silence demo scenario"
    )
    parser.add_argument("--customer", required=True, help="Customer ID from the what-if results")
    parser.add_argument("--step", required=True, type=int, help="Silent-day step from the what-if results")
    parser.add_argument("--data-dir", type=Path, default=Path("data/ui"))
    args = parser.parse_args()
    customer_silent(args.customer, args.step, args.data_dir)


if __name__ == "__main__":
    main()
