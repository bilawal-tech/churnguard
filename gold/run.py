from __future__ import annotations

import argparse
from datetime import date
from functools import reduce

from pyspark.sql import functions as F

from gold.features import build_churn_features
from gold.labels import (
    CUTOFF_DATES,
    LABEL_WINDOW_DAYS,
    active_customers_at_cutoff,
    build_churn_labels,
    eligible_cutoff_dates,
)
from gold.settings import SCORING_CUTOFF_DATE, load_gold_settings
from silver.common import read_silver_table
from silver.spark_session import build_spark


def main() -> None:
    parser = argparse.ArgumentParser(description="Build Gold churn datasets")
    parser.add_argument(
        "--scoring",
        action="store_true",
        help="Build active-customer features for the scoring cutoff",
    )
    parser.add_argument("--scoring-date", default=SCORING_CUTOFF_DATE)
    args = parser.parse_args()
    try:
        scoring_date = date.fromisoformat(args.scoring_date).isoformat()
    except ValueError as exc:
        parser.error(str(exc))

    settings = load_gold_settings()
    spark = build_spark("ChurnGuard-Gold", settings.silver_settings)
    try:
        read = lambda table: read_silver_table(spark, settings.silver_settings, table)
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

        if args.scoring:
            active = active_customers_at_cutoff(history, scoring_date)
            scoring = build_churn_features(
                active_customers=active,
                dim_customer=dim_customer,
                profile_events=profile_events,
                fact_usage=fact_usage,
                fact_recharge=fact_recharge,
                fact_package_events=fact_package_events,
                offers=offers,
                fact_offer_events=fact_offer_events,
                outages=outages,
                fact_tower_metrics=fact_tower_metrics,
                cutoff_date=scoring_date,
            )
            output = settings.gold_dir / "churn_scoring"
            output.parent.mkdir(parents=True, exist_ok=True)
            scoring.write.mode("overwrite").parquet(str(output))
            print(f"Wrote {scoring.count()} active scoring rows to {output}")
            return

        max_date = fact_usage.agg(F.max("event_date")).first()[0]
        cutoff_dates = eligible_cutoff_dates(max_date)
        skipped_cutoffs = tuple(
            cutoff for cutoff in CUTOFF_DATES if cutoff not in cutoff_dates
        )
        if skipped_cutoffs:
            print(
                "Skipping cutoffs without a complete "
                f"{LABEL_WINDOW_DAYS}-day label window: {skipped_cutoffs}"
            )
        if not cutoff_dates:
            raise ValueError(
                "Silver fact_usage has no configured cutoff with a complete "
                f"{LABEL_WINDOW_DAYS}-day label window"
            )

        cutoff_tables = []
        for cutoff_date in cutoff_dates:
            active = active_customers_at_cutoff(history, cutoff_date)
            features = build_churn_features(
                active_customers=active,
                dim_customer=dim_customer,
                profile_events=profile_events,
                fact_usage=fact_usage,
                fact_recharge=fact_recharge,
                fact_package_events=fact_package_events,
                offers=offers,
                fact_offer_events=fact_offer_events,
                outages=outages,
                fact_tower_metrics=fact_tower_metrics,
                cutoff_date=cutoff_date,
            )
            labels = build_churn_labels(
                active,
                history,
                cutoff_date=cutoff_date,
                label_window_days=LABEL_WINDOW_DAYS,
            )
            cutoff_tables.append(
                features.join(labels, "customer_id", "inner").withColumn(
                    "cutoff_date", F.lit(cutoff_date).cast("date")
                )
            )
        gold = reduce(
            lambda left, right: left.unionByName(right),
            cutoff_tables,
        )
        output = settings.gold_dir / "churn_features"
        output.parent.mkdir(parents=True, exist_ok=True)
        gold.write.mode("overwrite").partitionBy("cutoff_date").parquet(str(output))
        print(f"Wrote {gold.count()} cutoff rows to {output}")
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
