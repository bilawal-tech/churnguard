from __future__ import annotations

import json
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from silver.settings import load_silver_settings
from silver.spark_session import build_spark

RECHARGE_WINDOW_DAYS = 7
SPEND_WINDOW_DAYS = 14
CHURN_WINDOW_DAYS = 30
CI_Z_SCORE = 1.96
TREATMENT_GROUP = "treatment"
CONTROL_GROUP = "control"
ACCEPTED_ACTION = "ACCEPTED"
CONTROL_ACTION = "HELD"
BASE_COLUMNS = [
    "offer_id",
    "customer_id",
    "offer_type",
    "trigger_rule",
    "group",
    "final_action",
    "sent_date",
    "index_date",
]
METRICS = (
    ("recharge_amount_7d", "ci_recharge_amount_7d"),
    ("spend_14d", "ci_spend_14d"),
    ("churned_30d", "ci_churned_30d"),
)
SILVER_DIR = Path("data/silver")
UI_DIR = Path("data/ui")


def _qualified(alias: str, column: str):
    return F.col(f"{alias}.`{column}`")


def eligible_offers(offers: DataFrame, max_event_date) -> DataFrame:
    cutoff = F.date_sub(F.lit(max_event_date).cast("date"), CHURN_WINDOW_DAYS)
    is_treatment = (
        (F.col("`group`") == TREATMENT_GROUP)
        & F.col("sent_date").isNotNull()
    )
    is_control = (
        (F.col("`group`") == CONTROL_GROUP)
        & (F.col("final_action") == CONTROL_ACTION)
        & F.col("sent_date").isNotNull()
    )
    return (
        offers.where((is_treatment | is_control) & (F.col("sent_date") <= cutoff))
        .select(*BASE_COLUMNS[:-1])
        .withColumn("index_date", F.to_date("sent_date"))
    )


def _attach_window_sum(
    base: DataFrame,
    daily_values: DataFrame,
    window_days: int,
    output_column: str,
) -> DataFrame:
    joined = base.alias("o").join(
        daily_values.alias("d"),
        (_qualified("o", "customer_id") == _qualified("d", "customer_id"))
        & (_qualified("d", "event_date") > _qualified("o", "index_date"))
        & (
            _qualified("d", "event_date")
            <= F.date_add(_qualified("o", "index_date"), window_days)
        ),
        "left",
    )
    selected = joined.select(
        *[_qualified("o", column).alias(column) for column in base.columns],
        _qualified("d", "metric_value").alias("_metric_value"),
    )
    return selected.groupBy(*base.columns).agg(
        F.sum(F.coalesce(F.col("_metric_value"), F.lit(0))).alias(output_column)
    )


def _attach_churn_flag(
    base: DataFrame,
    churn_history: DataFrame,
) -> DataFrame:
    joined = base.alias("o").join(
        churn_history.alias("h"),
        (_qualified("o", "customer_id") == _qualified("h", "customer_id"))
        & (_qualified("h", "valid_from") > _qualified("o", "index_date"))
        & (
            _qualified("h", "valid_from")
            <= F.date_add(_qualified("o", "index_date"), CHURN_WINDOW_DAYS)
        ),
        "left",
    )
    selected = joined.select(
        *[_qualified("o", column).alias(column) for column in base.columns],
        _qualified("h", "valid_from").alias("_churn_date"),
    )
    return selected.groupBy(*base.columns).agg(
        F.max(F.when(F.col("_churn_date").isNotNull(), 1).otherwise(0)).alias(
            "churned_30d"
        )
    )


def build_offer_metrics(
    offers: DataFrame,
    fact_recharge: DataFrame,
    fact_usage: DataFrame,
    customer_status_history: DataFrame,
    max_event_date,
) -> DataFrame:
    """Build one row per eligible offer using only post-index observation windows."""
    base = eligible_offers(offers, max_event_date)

    daily_recharge = fact_recharge.groupBy("customer_id", "event_date").agg(
        F.sum(F.coalesce(F.col("amount_pkr"), F.lit(0))).alias("metric_value")
    )
    with_recharge = _attach_window_sum(
        base,
        daily_recharge,
        RECHARGE_WINDOW_DAYS,
        "recharge_amount_7d",
    )

    daily_spend = fact_usage.groupBy("customer_id", "event_date").agg(
        F.sum(F.coalesce(F.col("total_spend"), F.lit(0))).alias("metric_value")
    )
    with_spend = _attach_window_sum(
        with_recharge,
        daily_spend,
        SPEND_WINDOW_DAYS,
        "spend_14d",
    )

    churn_history = customer_status_history.where(
        F.col("status") == "CHURNED"
    ).select("customer_id", "valid_from")
    return _attach_churn_flag(with_spend, churn_history)


def summarize_segments(
    offer_metrics: DataFrame,
    segment_columns: list[str],
) -> DataFrame:
    expressions = [
        F.coalesce(
            F.sum(F.when(F.col("`group`") == TREATMENT_GROUP, 1).otherwise(0)),
            F.lit(0),
        ).alias("n_treatment"),
        F.coalesce(
            F.sum(F.when(F.col("`group`") == CONTROL_GROUP, 1).otherwise(0)),
            F.lit(0),
        ).alias("n_control"),
        F.coalesce(
            F.sum(
                F.when(
                    (F.col("`group`") == TREATMENT_GROUP)
                    & F.col("sent_date").isNotNull(),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("_n_sent"),
        F.coalesce(
            F.sum(
                F.when(
                    (F.col("`group`") == TREATMENT_GROUP)
                    & (F.col("final_action") == ACCEPTED_ACTION),
                    1,
                ).otherwise(0)
            ),
            F.lit(0),
        ).alias("_n_accepted"),
    ]
    for metric, _ in METRICS:
        expressions.extend(
            [
                F.avg(
                    F.when(F.col("`group`") == TREATMENT_GROUP, F.col(metric))
                ).alias(f"_mean_t_{metric}"),
                F.avg(
                    F.when(F.col("`group`") == CONTROL_GROUP, F.col(metric))
                ).alias(f"_mean_c_{metric}"),
                F.var_samp(
                    F.when(F.col("`group`") == TREATMENT_GROUP, F.col(metric))
                ).alias(f"_var_t_{metric}"),
                F.var_samp(
                    F.when(F.col("`group`") == CONTROL_GROUP, F.col(metric))
                ).alias(f"_var_c_{metric}"),
            ]
        )

    aggregated = (
        offer_metrics.groupBy(*segment_columns).agg(*expressions)
        if segment_columns
        else offer_metrics.agg(*expressions)
    )
    summary = aggregated.withColumn(
        "acceptance_rate",
        F.when(
            F.col("_n_sent") > 0,
            F.col("_n_accepted") / F.col("_n_sent"),
        ),
    )
    for metric, ci_prefix in METRICS:
        mean_t = F.col(f"_mean_t_{metric}")
        mean_c = F.col(f"_mean_c_{metric}")
        n_treatment = F.col("n_treatment")
        n_control = F.col("n_control")
        uplift = F.when(
            (n_treatment > 0) & (n_control > 0),
            mean_t - mean_c,
        )
        standard_error = F.sqrt(
            F.col(f"_var_t_{metric}") / n_treatment
            + F.col(f"_var_c_{metric}") / n_control
        )
        valid_interval = (n_treatment >= 2) & (n_control >= 2)
        summary = (
            summary.withColumn(f"uplift_{metric}", uplift)
            .withColumn(
                f"{ci_prefix}_low",
                F.when(valid_interval, uplift - CI_Z_SCORE * standard_error),
            )
            .withColumn(
                f"{ci_prefix}_high",
                F.when(valid_interval, uplift + CI_Z_SCORE * standard_error),
            )
        )
    return summary.select(
        *segment_columns,
        "n_treatment",
        "n_control",
        "acceptance_rate",
        *[
            column
            for metric, ci_prefix in METRICS
            for column in (
                f"uplift_{metric}",
                f"{ci_prefix}_low",
                f"{ci_prefix}_high",
            )
        ],
    )


def add_ui_compatibility_rows(
    summary: DataFrame,
    offers: DataFrame,
) -> DataFrame:
    """Keep the existing dashboard's group/final_action/count rows in its file."""
    output_columns = [*summary.columns, "group", "final_action", "n"]
    analysis_rows = (
        summary.withColumn("group", F.lit(None).cast("string"))
        .withColumn("final_action", F.lit(None).cast("string"))
        .withColumn("n", F.lit(None).cast("long"))
        .select(*output_columns)
    )
    legacy_rows = (
        offers.groupBy("group", "offer_type", "final_action")
        .count()
        .withColumnRenamed("count", "n")
        .withColumn("trigger_rule", F.lit(None).cast("string"))
    )
    schema_types = {field.name: field.dataType for field in summary.schema.fields}
    for column in summary.columns:
        if column not in legacy_rows.columns:
            legacy_rows = legacy_rows.withColumn(
                column,
                F.lit(None).cast(schema_types[column]),
            )
    return analysis_rows.unionByName(
        legacy_rows.select(*output_columns)
    )


def _row_dict(row) -> dict[str, Any]:
    return row.asDict(recursive=True)


def analyze_offers(
    offers: DataFrame,
    fact_recharge: DataFrame,
    fact_usage: DataFrame,
    customer_status_history: DataFrame,
    max_event_date,
) -> tuple[DataFrame, dict[str, Any]]:
    metrics = build_offer_metrics(
        offers,
        fact_recharge,
        fact_usage,
        customer_status_history,
        max_event_date,
    )
    summary = summarize_segments(metrics, ["offer_type", "trigger_rule"])
    type_summary = summarize_segments(metrics, ["offer_type"])
    overall_summary = summarize_segments(metrics, [])
    overall_row = overall_summary.first()
    by_offer_type = [
        _row_dict(row)
        for row in type_summary.orderBy("offer_type").collect()
    ]
    eligible_count = metrics.count()
    analysis = {
        "max_event_date": str(max_event_date),
        "eligible_offer_count": int(eligible_count),
        "overall": _row_dict(overall_row),
        "by_offer_type": by_offer_type,
    }
    return summary, analysis


def main() -> None:
    spark_settings = load_silver_settings()
    spark = build_spark("ChurnGuard-Offers-Analysis", spark_settings)
    try:
        offers = spark.read.parquet(str(SILVER_DIR / "offers"))
        recharge = spark.read.parquet(
            str(SILVER_DIR / "fact_recharge"),
            columns=["customer_id", "event_date", "amount_pkr"],
        )
        usage = spark.read.parquet(
            str(SILVER_DIR / "fact_usage"),
            columns=["customer_id", "event_date", "total_spend"],
        )
        history = spark.read.parquet(
            str(SILVER_DIR / "customer_status_history"),
            columns=["customer_id", "status", "valid_from"],
        )
        max_event_date = usage.agg(F.max("event_date").alias("max_date")).first()[
            "max_date"
        ]
        if max_event_date is None:
            raise ValueError("fact_usage contains no event_date values")

        summary, analysis = analyze_offers(
            offers,
            recharge,
            usage,
            history,
            max_event_date,
        )
        ui_summary = add_ui_compatibility_rows(summary, offers)
        UI_DIR.mkdir(parents=True, exist_ok=True)
        ui_summary.write.mode("overwrite").parquet(
            str(UI_DIR / "offers_summary.parquet")
        )
        (UI_DIR / "offers_analysis.json").write_text(
            json.dumps(analysis, indent=2, default=str),
            encoding="utf-8",
        )
        print(json.dumps(analysis, indent=2, default=str))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
