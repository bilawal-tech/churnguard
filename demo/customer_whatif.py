from __future__ import annotations

import argparse
import json
from pathlib import Path
from typing import Any

import joblib
import pandas as pd
from pyspark.sql import functions as F

from gold.features import build_churn_features
from gold.labels import active_customers_at_cutoff
from gold.settings import load_gold_settings
from silver.spark_session import build_spark
from ui.zones import rank_zone

CUTOFF_DATE = "2026-09-27"
DEFAULT_STEPS = (0, 3, 7, 14, 21)
MODEL_PATH = Path("data/models/churn_model.joblib")
SCORES_PATH = Path("data/ui/churn_scores.parquet")
OVERVIEW_PATH = Path("data/ui/customer_overview.parquet")
WHATIF_PATH = Path("data/demo/customer_whatif.json")


def _choose_customer(
    customer_id: str | None,
    overview: pd.DataFrame,
    scores: pd.DataFrame,
    scoring: pd.DataFrame,
) -> str:
    active_ids = set(
        overview.loc[overview["current_status"].eq("ACTIVE"), "customer_id"]
    )
    scored = scores.loc[scores["customer_id"].isin(active_ids)].copy()
    scored = scored.merge(
        overview[["customer_id", "zone"]],
        on="customer_id",
        how="left",
        validate="one_to_one",
    )
    scored = scored.merge(
        scoring[["customer_id", "active_days_30d"]],
        on="customer_id",
        how="inner",
        validate="one_to_one",
    )
    if customer_id is not None:
        if customer_id not in set(scored["customer_id"]):
            raise ValueError(f"Customer is not an ACTIVE scored customer: {customer_id}")
        return customer_id

    eligible = scored.loc[
        scored["zone"].eq("GREEN") & scored["active_days_30d"].ge(20)
    ].copy()
    if eligible.empty:
        raise ValueError(
            "No ACTIVE GREEN customer with at least 20 active days is available"
        )
    median_probability = eligible["churn_probability"].median()
    eligible["_median_distance"] = (
        eligible["churn_probability"] - median_probability
    ).abs()
    return str(
        eligible.sort_values(
            ["_median_distance", "customer_id"], kind="stable"
        ).iloc[0]["customer_id"]
    )


def _zone_for_probability(
    customer_id: str,
    probability: float,
    overview: pd.DataFrame,
    scores: pd.DataFrame,
) -> str:
    active_ids = set(
        overview.loc[overview["current_status"].eq("ACTIVE"), "customer_id"]
    )
    ranked = scores.loc[
        scores["customer_id"].isin(active_ids),
        ["customer_id", "churn_probability"],
    ].copy()
    matches = ranked.index[ranked["customer_id"].eq(customer_id)]
    if len(matches) != 1:
        raise ValueError(f"Expected one original score for customer {customer_id}")
    ranked.loc[matches[0], "churn_probability"] = probability
    ranked["current_status"] = "ACTIVE"
    zones = rank_zone(ranked)
    return str(zones.loc[zones["customer_id"].eq(customer_id), "zone"].iloc[0])


def _load_model(path: Path) -> tuple[Any, list[str]]:
    if not path.exists():
        raise FileNotFoundError(
            f"Saved churn model not found: {path}. Run python -m churn_model.train first."
        )
    artifact = joblib.load(path)
    if not isinstance(artifact, dict) or "model" not in artifact or "feature_columns" not in artifact:
        raise ValueError(f"Invalid churn model artifact: {path}")
    return artifact["model"], list(artifact["feature_columns"])


def customer_whatif(
    customer_id: str | None = None,
    steps: tuple[int, ...] | list[int] = DEFAULT_STEPS,
    root: Path = Path.cwd(),
) -> dict[str, Any]:
    root = Path(root)
    steps = tuple(steps)
    if not steps or any(step < 0 for step in steps):
        raise ValueError("--steps must contain non-negative integers")
    if len(set(steps)) != len(steps):
        raise ValueError("--steps must not contain duplicates")

    model, feature_columns = _load_model(root / MODEL_PATH)
    scores = pd.read_parquet(root / SCORES_PATH)
    overview = pd.read_parquet(root / OVERVIEW_PATH)
    settings = load_gold_settings()
    spark = build_spark("ChurnGuard-Customer-WhatIf", settings.silver_settings)
    try:
        silver = settings.silver_dir
        read = lambda table: spark.read.parquet(str(silver / table))
        history = read("customer_status_history")
        dim_customer = read("dim_customer")
        profile_events = read("profile_events")
        fact_usage = read("fact_usage")
        fact_recharge = read("fact_recharge")
        fact_package_events = read("fact_package_events")
        offers = read("offers")
        fact_offer_events = read("fact_offer_events")
        outages = read("outages")
        fact_tower_metrics = read("fact_tower_metrics")
        scoring_spark = spark.read.parquet(
            str(settings.gold_dir / "churn_scoring")
        )
        scoring_summary = scoring_spark.select(
            "customer_id", "active_days_30d"
        ).toPandas()
        selected_customer = _choose_customer(
            customer_id, overview, scores, scoring_summary
        )
        print(f"Customer ID: {selected_customer}")

        active = active_customers_at_cutoff(history, CUTOFF_DATE).where(
            F.col("customer_id") == selected_customer
        )
        target_usage = fact_usage.where(
            F.col("customer_id") == selected_customer
        ).cache()
        scenario_results = []
        for silent_days in steps:
            usage = target_usage.where(
                ~(
                    F.col("event_date")
                    > F.date_sub(F.lit(CUTOFF_DATE).cast("date"), silent_days)
                )
            )
            features = build_churn_features(
                active_customers=active,
                dim_customer=dim_customer,
                profile_events=profile_events,
                fact_usage=usage,
                fact_recharge=fact_recharge,
                fact_package_events=fact_package_events,
                offers=offers,
                fact_offer_events=fact_offer_events,
                outages=outages,
                fact_tower_metrics=fact_tower_metrics,
                cutoff_date=CUTOFF_DATE,
            ).select(*feature_columns)
            feature_row = features.toPandas()
            if len(feature_row) != 1:
                raise ValueError(
                    f"Expected one scoring row for customer {selected_customer}, "
                    f"found {len(feature_row)}"
                )
            probability = float(model.predict_proba(feature_row)[:, 1][0])
            zone = _zone_for_probability(
                selected_customer, probability, overview, scores
            )
            scenario_results.append(
                {
                    "silent_days": silent_days,
                    "churn_probability": probability,
                    "zone": zone,
                }
            )

        result = {
            "customer_id": selected_customer,
            "steps": scenario_results,
        }
        output_path = root / WHATIF_PATH
        output_path.parent.mkdir(parents=True, exist_ok=True)
        output_path.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
        print(f"What-if results written to {output_path}")
        return result
    finally:
        spark.stop()


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Score usage-silence what-if scenarios for one customer"
    )
    parser.add_argument("--customer", help="ACTIVE customer ID; defaults to a median GREEN customer")
    parser.add_argument(
        "--steps",
        nargs="+",
        type=int,
        default=list(DEFAULT_STEPS),
        help="Silent-day scenarios (default: 0 3 7 14 21)",
    )
    args = parser.parse_args()
    customer_whatif(args.customer, args.steps)


if __name__ == "__main__":
    main()
