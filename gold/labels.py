from __future__ import annotations

from datetime import date, timedelta

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

CUTOFF_DATES = (
    "2026-06-02",
    "2026-06-16",
    "2026-06-30",
    "2026-07-14",
    "2026-07-28",
    "2026-08-11",
    "2026-08-25",
    "2026-09-08",
    "2026-09-22",
    "2026-10-06",
)
CUTOFF_DATE = CUTOFF_DATES[-1]
LABEL_WINDOW_DAYS = 60


def eligible_cutoff_dates(max_event_date: date | str | None) -> tuple[str, ...]:
    if max_event_date is None:
        raise ValueError("Silver fact_usage has no event_date; cannot validate cutoffs")
    latest_event_date = date.fromisoformat(str(max_event_date)[:10])
    return tuple(
        cutoff
        for cutoff in CUTOFF_DATES
        if date.fromisoformat(cutoff) + timedelta(days=LABEL_WINDOW_DAYS)
        <= latest_event_date
    )


def active_customers_at_cutoff(
    status_history: DataFrame,
    cutoff_date: str = CUTOFF_DATE,
) -> DataFrame:
    cutoff = F.lit(cutoff_date).cast("date")
    return (
        status_history.where(
            (F.col("status") == "ACTIVE")
            & (F.col("valid_from") <= cutoff)
            & (F.col("valid_to").isNull() | (F.col("valid_to") > cutoff))
        )
        .select("customer_id")
        .distinct()
    )


def build_churn_labels(
    active_customers: DataFrame,
    status_history: DataFrame,
    cutoff_date: str = CUTOFF_DATE,
    label_window_days: int = LABEL_WINDOW_DAYS,
) -> DataFrame:
    start = F.date_add(F.lit(cutoff_date).cast("date"), 1)
    end = F.date_add(F.lit(cutoff_date).cast("date"), label_window_days)
    churned = (
        status_history.where(
            (F.col("status") == "CHURNED")
            & (F.col("valid_from") >= start)
            & (F.col("valid_from") <= end)
        )
        .select("customer_id")
        .distinct()
        .withColumn("churned_60d", F.lit(1))
    )
    return (
        active_customers.join(churned, "customer_id", "left")
        .withColumn("churned_60d", F.coalesce(F.col("churned_60d"), F.lit(0)))
    )
