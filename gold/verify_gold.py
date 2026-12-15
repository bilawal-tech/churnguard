from __future__ import annotations

from pyspark.sql import DataFrame, functions as F

from gold.labels import (
    active_customers_at_cutoff,
    eligible_cutoff_dates,
)
from gold.settings import load_gold_settings
from silver.common import read_silver_table
from silver.spark_session import build_spark

FORBIDDEN_COLUMNS = {
    "churn_reason",
    "at_risk",
    "inactivity_days",
    "transition_date",
    "status",
    "valid_from",
    "valid_to",
}
REQUIRED_FEATURE_COLUMNS = {
    "active_days_7d",
    "days_since_last_usage",
    "zero_usage_7d",
    "usage_ratio_7d_30d",
    "never_recharged",
    "dropped_calls_ratio_30d",
    "balance_proxy",
    "days_since_balance_event",
    "spend_from_balance_since_balance_event",
    "balance_est",
    "low_balance_flag",
    "usage_drop_ratio",
    "usage_last3d_vs_prev4d",
    "dropped_call_rate_7d",
    "recharge_overdue_ratio",
    "days_to_package_expiry",
    "consecutive_zero_usage_days",
}


def _active_customer_counts_by_cutoff(
    history: DataFrame,
    cutoff_dates: set[str],
) -> dict[str, int]:
    return {
        cutoff: active_customers_at_cutoff(history, cutoff).count()
        for cutoff in sorted(cutoff_dates)
    }


def main() -> None:
    settings = load_gold_settings()
    spark = build_spark("ChurnGuard-Gold-Verify", settings.silver_settings)
    passed = True
    try:
        gold = spark.read.parquet(str(settings.gold_dir / "churn_features"))
        history = spark.read.parquet(
            str(settings.silver_dir / "customer_status_history")
        )
        fact_usage = read_silver_table(
            spark,
            settings.silver_settings,
            "fact_usage",
        )
        max_event_date = fact_usage.agg(F.max("event_date")).first()[0]
        expected_cutoffs = eligible_cutoff_dates(max_event_date)
        if not expected_cutoffs:
            raise ValueError(
                "Silver fact_usage has no configured cutoff with a complete "
                "60-day label window"
            )
        missing_columns = sorted(
            {"customer_id", "cutoff_date", "churned_60d"}.difference(gold.columns)
        )
        forbidden = sorted(FORBIDDEN_COLUMNS.intersection(gold.columns))
        missing_features = sorted(
            REQUIRED_FEATURE_COLUMNS.difference(gold.columns)
        )
        all_cutoffs_present = (
            gold.where(gold["cutoff_date"].isNull()).limit(1).count() == 0
        )
        actual_cutoffs = set()
        for row in gold.select("cutoff_date").distinct().collect():
            cutoff_value = row["cutoff_date"]
            if cutoff_value is not None:
                actual_cutoffs.add(
                    cutoff_value.strftime("%Y-%m-%d")
                    if hasattr(cutoff_value, "strftime")
                    else str(cutoff_value)
                )
        active_customer_counts = _active_customer_counts_by_cutoff(
            history, actual_cutoffs
        )
        expected_total_rows = sum(active_customer_counts.values())
        expected_cutoff_set = set(expected_cutoffs)
        missing_cutoffs = sorted(expected_cutoff_set - actual_cutoffs)
        extra_cutoffs = sorted(actual_cutoffs - expected_cutoff_set)
        cutoffs_match = not missing_cutoffs and not extra_cutoffs
        if not cutoffs_match:
            print(
                f"cutoff mismatch: missing: {missing_cutoffs}, "
                f"extra: {extra_cutoffs}"
            )

        checks = [
            ("required columns present", not missing_columns),
            ("all feature cutoffs are non-null", all_cutoffs_present),
            (
                "all eligible configured cutoffs present",
                cutoffs_match,
            ),
            ("no forbidden columns", not forbidden),
            ("new feature columns present", not missing_features),
        ]
        if missing_columns:
            print(f"missing_columns={missing_columns}")
        if forbidden:
            print(f"forbidden_columns={forbidden}")
        if missing_features:
            print(f"missing_feature_columns={missing_features}")

        total_rows = gold.count()
        for cutoff in sorted(actual_cutoffs):
            cohort = gold.where(
                F.to_date("cutoff_date") == F.lit(cutoff).cast("date")
            )
            rows = cohort.count()
            expected = active_customer_counts[cutoff]
            unique = rows == cohort.select("customer_id").distinct().count()
            label_nulls = cohort.where(cohort["churned_60d"].isNull()).count()
            if not missing_features:
                null_feature_count = F.lit(0)
                for column in REQUIRED_FEATURE_COLUMNS:
                    null_feature_count = (
                        null_feature_count
                        + F.col(column).isNull().cast("long")
                    )
                null_feature_values = cohort.agg(
                    F.sum(null_feature_count).alias("null_feature_values")
                ).first()["null_feature_values"]
            else:
                null_feature_values = -1
            class_counts = {
                row["churned_60d"]: row["count"]
                for row in cohort.groupBy("churned_60d").count().collect()
            }
            churned = class_counts.get(1, 0)
            label_rate = churned / rows if rows else 0.0
            print(
                f"{cutoff}: rows={rows}, expected_active={expected}, "
                f"label_rate={label_rate:.6f}, class_counts={class_counts}"
            )
            checks.extend(
                [
                    (f"{cutoff}: customer_id unique", unique),
                    (f"{cutoff}: active cohort row count", rows == expected),
                    (f"{cutoff}: labels non-null", label_nulls == 0),
                    (
                        f"{cutoff}: feature values non-null",
                        null_feature_values == 0,
                    ),
                ]
            )
        checks.extend(
            [
                (
                    "total row count matches all cohorts",
                    total_rows == expected_total_rows,
                ),
            ]
        )
        for name, result in checks:
            print(f"{'PASS' if result else 'FAIL'}: {name}")
            passed = passed and result
        print(
            f"total_rows={total_rows}, "
            f"expected_total_rows={expected_total_rows}"
        )
    except Exception as exc:
        passed = False
        print(f"FAIL: verification error: {exc}")
    finally:
        spark.stop()
    print(f"RESULT {'PASS' if passed else 'FAIL'}")
    if not passed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
