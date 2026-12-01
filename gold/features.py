from __future__ import annotations

from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F

from gold.labels import CUTOFF_DATE

USAGE_MEASURES = (
    "total_data_mb",
    "total_call_min",
    "sms_count",
    "total_spend",
    "dropped_calls",
)
CATEGORICAL_FEATURES = ("segment", "arpu_band", "device_type", "age_band", "city")
EVENT_TIME_ACTIONS = ("PURCHASE", "AUTO_RENEW", "ADDON_PURCHASE")


def _sum_if(condition, column: str):
    return F.sum(
        F.when(condition, F.coalesce(F.col(column), F.lit(0))).otherwise(F.lit(0))
    )


def _join_aggregate(base: DataFrame, aggregate: DataFrame) -> DataFrame:
    return base.join(aggregate, "customer_id", "left")


def build_churn_features(
    active_customers: DataFrame,
    dim_customer: DataFrame,
    profile_events: DataFrame,
    fact_usage: DataFrame,
    fact_recharge: DataFrame,
    fact_package_events: DataFrame,
    offers: DataFrame,
    fact_offer_events: DataFrame,
    outages: DataFrame,
    fact_tower_metrics: DataFrame,
    cutoff_date: str = CUTOFF_DATE,
) -> DataFrame:
    cutoff = F.lit(cutoff_date).cast("date")
    day_3_start = F.date_sub(cutoff, 3)
    day_7_start = F.date_sub(cutoff, 7)
    day_30_start = F.date_sub(cutoff, 30)
    previous_28_start = F.date_sub(cutoff, 35)

    static_profile = dim_customer.select(
        "customer_id",
        "home_tower_id",
        "signup_date",
        "segment",
        "device_type",
        "city",
    )
    profile_order = Window.partitionBy("customer_id").orderBy(
        F.col("profile_version").desc_nulls_last(),
        F.col("event_time").desc(),
        F.col("event_id").desc(),
    )
    cutoff_profile = (
        profile_events.where(F.col("event_date") < cutoff)
        .withColumn("_rn", F.row_number().over(profile_order))
        .where(F.col("_rn") == 1)
        .select("customer_id", "arpu_band", "age_band")
    )
    profile = static_profile.join(cutoff_profile, "customer_id", "left")
    base = active_customers.join(profile, "customer_id", "left").withColumn(
        "tenure_days",
        F.greatest(F.datediff(cutoff, F.col("signup_date")), F.lit(0)),
    ).drop("signup_date")

    usage = fact_usage.where(F.col("event_date") < cutoff)
    in_7d = F.col("event_date") >= day_7_start
    in_30d = F.col("event_date") >= day_30_start
    in_last_3d = F.col("event_date") >= day_3_start
    in_previous_4d = (
        (F.col("event_date") >= day_7_start)
        & (F.col("event_date") < day_3_start)
    )
    in_previous_28d = (
        (F.col("event_date") >= previous_28_start)
        & (F.col("event_date") < day_7_start)
    )
    usage_aggs = [
        _sum_if(in_7d, column).alias(f"{column}_7d")
        for column in USAGE_MEASURES
    ] + [
        _sum_if(in_30d, column).alias(f"{column}_30d")
        for column in USAGE_MEASURES
    ]
    usage_aggs.extend(
        [
            F.countDistinct(F.when(in_7d, F.col("event_date"))).alias(
                "active_days_7d"
            ),
            F.countDistinct(F.when(in_30d, F.col("event_date"))).alias(
                "active_days_30d"
            ),
            _sum_if(in_7d, "total_data_mb").alias("_data_7d"),
            _sum_if(in_7d, "total_call_min").alias("_calls_7d"),
            _sum_if(in_7d, "sms_count").alias("_sms_7d"),
            _sum_if(in_previous_28d, "total_data_mb").alias("_data_previous_28d"),
            _sum_if(in_previous_28d, "total_call_min").alias("_calls_previous_28d"),
            _sum_if(in_previous_28d, "sms_count").alias("_sms_previous_28d"),
            _sum_if(in_last_3d, "total_data_mb").alias("_data_last_3d"),
            _sum_if(in_last_3d, "total_call_min").alias("_calls_last_3d"),
            _sum_if(in_last_3d, "sms_count").alias("_sms_last_3d"),
            _sum_if(in_previous_4d, "total_data_mb").alias("_data_previous_4d"),
            _sum_if(in_previous_4d, "total_call_min").alias("_calls_previous_4d"),
            _sum_if(in_previous_4d, "sms_count").alias("_sms_previous_4d"),
            F.max("event_date").alias("_last_usage_date"),
        ]
    )
    usage_agg = usage.groupBy("customer_id").agg(*usage_aggs)
    last_nonzero_usage = (
        usage.groupBy("customer_id", "event_date")
        .agg(
            (
                F.sum(F.coalesce(F.col("total_data_mb"), F.lit(0)))
                + F.sum(F.coalesce(F.col("total_call_min"), F.lit(0)))
                + F.sum(F.coalesce(F.col("sms_count"), F.lit(0)))
            ).alias("_daily_usage")
        )
        .where(F.col("_daily_usage") > 0)
        .groupBy("customer_id")
        .agg(F.max("event_date").alias("_last_nonzero_usage_date"))
    )
    usage_agg = usage_agg.join(last_nonzero_usage, "customer_id", "left")
    base = _join_aggregate(base, usage_agg)
    previous_weekly_average = (
        F.coalesce(F.col("_data_previous_28d"), F.lit(0))
        + F.coalesce(F.col("_calls_previous_28d"), F.lit(0))
    ) / F.lit(4.0)
    recent_usage = (
        F.coalesce(F.col("_data_7d"), F.lit(0))
        + F.coalesce(F.col("_calls_7d"), F.lit(0))
    )
    recent_total_usage = recent_usage + F.coalesce(F.col("_sms_7d"), F.lit(0))
    previous_weekly_total = (
        F.coalesce(F.col("_data_previous_28d"), F.lit(0))
        + F.coalesce(F.col("_calls_previous_28d"), F.lit(0))
        + F.coalesce(F.col("_sms_previous_28d"), F.lit(0))
    ) / F.lit(4.0)
    last_3d_total = (
        F.coalesce(F.col("_data_last_3d"), F.lit(0))
        + F.coalesce(F.col("_calls_last_3d"), F.lit(0))
        + F.coalesce(F.col("_sms_last_3d"), F.lit(0))
    )
    previous_4d_total = (
        F.coalesce(F.col("_data_previous_4d"), F.lit(0))
        + F.coalesce(F.col("_calls_previous_4d"), F.lit(0))
        + F.coalesce(F.col("_sms_previous_4d"), F.lit(0))
    )
    base = base.withColumn(
        "usage_change_7d_pct",
        F.least(
            F.lit(300.0),
            F.greatest(
                F.lit(-100.0),
                F.when(
                    previous_weekly_average > 0,
                    (recent_usage - previous_weekly_average)
                    / previous_weekly_average
                    * 100.0,
                ).otherwise(F.lit(0.0)),
            ),
        ),
    ).withColumn(
        "usage_drop_ratio",
        F.least(
            F.lit(3.0),
            F.greatest(
                F.lit(0.0),
                F.when(
                    previous_weekly_total > 0,
                    recent_total_usage / previous_weekly_total,
                ).otherwise(F.lit(0.0)),
            ),
        ),
    ).withColumn(
        "usage_last3d_vs_prev4d",
        F.least(
            F.lit(3.0),
            F.greatest(
                F.lit(0.0),
                F.when(
                    previous_4d_total > 0,
                    (last_3d_total / F.lit(3.0))
                    / (previous_4d_total / F.lit(4.0)),
                ).otherwise(F.lit(0.0)),
            ),
        ),
    ).withColumn(
        "dropped_call_rate_7d",
        F.coalesce(F.col("dropped_calls_7d"), F.lit(0))
        / F.greatest(
            F.coalesce(F.col("total_call_min_7d"), F.lit(0)) / F.lit(3.0),
            F.lit(1.0),
        ),
    ).withColumn(
        "days_since_last_usage",
        F.when(
            F.col("_last_usage_date").isNull(),
            F.lit(999),
        ).otherwise(F.datediff(cutoff, F.col("_last_usage_date"))),
    ).withColumn(
        "zero_usage_7d",
        F.when(
            recent_usage + F.coalesce(F.col("_sms_7d"), F.lit(0)) == 0,
            F.lit(1),
        ).otherwise(F.lit(0)),
    ).withColumn(
        "consecutive_zero_usage_days",
        F.when(
            F.col("_last_nonzero_usage_date").isNull(),
            F.lit(999),
        ).otherwise(
            F.greatest(
                F.datediff(cutoff, F.col("_last_nonzero_usage_date")) - F.lit(1),
                F.lit(0),
            )
        ),
    ).withColumn(
        "usage_ratio_7d_30d",
        F.when(
            (
                F.coalesce(F.col("total_data_mb_30d"), F.lit(0))
                + F.coalesce(F.col("total_call_min_30d"), F.lit(0))
                + F.coalesce(F.col("sms_count_30d"), F.lit(0))
            )
            > 0,
            (
                recent_usage + F.coalesce(F.col("_sms_7d"), F.lit(0))
            )
            / (
                (
                    F.coalesce(F.col("total_data_mb_30d"), F.lit(0))
                    + F.coalesce(F.col("total_call_min_30d"), F.lit(0))
                    + F.coalesce(F.col("sms_count_30d"), F.lit(0))
                )
                / 30.0
                * 7.0
            ),
        ).otherwise(F.lit(0.0)),
    ).drop(
        "_data_7d",
        "_calls_7d",
        "_sms_7d",
        "_data_previous_28d",
        "_calls_previous_28d",
        "_sms_previous_28d",
        "_data_last_3d",
        "_calls_last_3d",
        "_sms_last_3d",
        "_data_previous_4d",
        "_calls_previous_4d",
        "_sms_previous_4d",
        "_last_usage_date",
        "_last_nonzero_usage_date",
    )

    recharge = fact_recharge.where(F.col("event_date") < cutoff)
    recharge_gap_window = Window.partitionBy("customer_id").orderBy("event_date")
    recharge_gaps = (
        recharge.select("customer_id", "event_date")
        .distinct()
        .withColumn(
            "_previous_recharge_date",
            F.lag("event_date").over(recharge_gap_window),
        )
        .withColumn(
            "_gap_days",
            F.datediff("event_date", "_previous_recharge_date"),
        )
        .where(F.col("_gap_days").isNotNull())
        .groupBy("customer_id")
        .agg(F.avg("_gap_days").alias("_average_recharge_gap"))
    )
    recharge_agg = recharge.groupBy("customer_id").agg(
        F.sum(
            F.when(F.col("event_date") >= day_30_start, 1).otherwise(0)
        ).alias("recharge_count_30d"),
        F.sum(
            F.when(
                F.col("event_date") >= day_30_start,
                F.coalesce(F.col("amount_pkr"), F.lit(0)),
            ).otherwise(F.lit(0))
        ).alias("recharge_amount_30d"),
        F.max("event_date").alias("_last_recharge_date"),
    ).join(recharge_gaps, "customer_id", "left")
    base = _join_aggregate(base, recharge_agg).withColumn(
        "days_since_last_recharge",
        F.when(
            F.col("_last_recharge_date").isNull(),
            F.lit(999),
        ).otherwise(F.datediff(cutoff, F.col("_last_recharge_date"))),
    ).withColumn(
        "never_recharged",
        F.when(F.col("_last_recharge_date").isNull(), F.lit(1)).otherwise(F.lit(0)),
    ).withColumn(
        "recharge_overdue_ratio",
        F.when(
            F.col("_last_recharge_date").isNull(),
            F.lit(0.0),
        ).otherwise(
            F.col("days_since_last_recharge")
            / F.greatest(
                F.coalesce(F.col("_average_recharge_gap"), F.lit(1.0)),
                F.lit(1.0),
            )
        ),
    ).drop("_last_recharge_date", "_average_recharge_gap")

    package_events = fact_package_events.where(F.col("event_date") < cutoff)
    balance_events = (
        recharge.select(
            "customer_id",
            "event_time",
            "event_date",
            "event_id",
            "balance_after",
        )
        .unionByName(
            package_events.select(
                "customer_id",
                "event_time",
                "event_date",
                "event_id",
                "balance_after",
            )
        )
        .where(F.col("balance_after").isNotNull())
    )
    balance_order = Window.partitionBy("customer_id").orderBy(
        F.col("event_time").desc(),
        F.col("event_id").desc(),
    )
    latest_balance = (
        balance_events.withColumn("_rn", F.row_number().over(balance_order))
        .where(F.col("_rn") == 1)
        .select(
            "customer_id",
            F.col("balance_after").alias("balance_proxy"),
            F.col("event_date").alias("_balance_event_date"),
            F.col("event_time").alias("_balance_event_time"),
        )
    )
    usage_after_balance = (
        usage.alias("u")
        .join(
            latest_balance.select(
                F.col("customer_id").alias("_balance_customer_id"),
                "_balance_event_time",
            ).alias("b"),
            (F.col("u.customer_id") == F.col("b._balance_customer_id"))
            & (F.col("u.event_time") > F.col("b._balance_event_time")),
            "inner",
        )
        .groupBy(F.col("u.customer_id").alias("customer_id"))
        .agg(
            F.sum(
                F.coalesce(F.col("u.spend_from_balance"), F.lit(0))
            ).alias("spend_from_balance_since_balance_event")
        )
    )
    base = _join_aggregate(
        base,
        latest_balance.select(
            "customer_id", "balance_proxy", "_balance_event_date"
        ),
    )
    base = _join_aggregate(base, usage_after_balance).withColumn(
        "balance_proxy",
        F.when(F.col("segment") == "postpaid", F.lit(0.0)).otherwise(
            F.coalesce(F.col("balance_proxy"), F.lit(0.0))
        ),
    ).withColumn(
        "days_since_balance_event",
        F.when(F.col("segment") == "postpaid", F.lit(0)).otherwise(
            F.when(
                F.col("_balance_event_date").isNull(),
                F.lit(999),
            ).otherwise(F.datediff(cutoff, F.col("_balance_event_date")))
        ),
    ).withColumn(
        "spend_from_balance_since_balance_event",
        F.when(F.col("segment") == "postpaid", F.lit(0.0)).otherwise(
            F.coalesce(
                F.col("spend_from_balance_since_balance_event"),
                F.lit(0.0),
            )
        ),
    ).withColumn(
        "balance_est",
        F.when(F.col("segment") == "postpaid", F.lit(0.0)).otherwise(
            F.greatest(
                F.col("balance_proxy")
                - F.col("spend_from_balance_since_balance_event"),
                F.lit(0.0),
            )
        ),
    ).withColumn(
        "low_balance_flag",
        F.when(F.col("segment") == "postpaid", F.lit(0)).otherwise(
            F.when(
                F.col("_balance_event_date").isNotNull()
                & (F.col("balance_est") < 50),
                F.lit(1),
            ).otherwise(F.lit(0))
        ),
    ).drop("_balance_event_date")

    package_agg = package_events.groupBy("customer_id").agg(
        F.sum(F.when(F.col("action") == "PURCHASE", 1).otherwise(0)).alias(
            "purchases_count"
        ),
        F.sum(F.when(F.col("action") == "AUTO_RENEW", 1).otherwise(0)).alias(
            "renewals"
        ),
    )
    base = _join_aggregate(base, package_agg)

    order = Window.partitionBy("subscription_id").orderBy(
        F.col("event_time").desc(), F.col("event_id").desc()
    )
    latest_package_state = (
        package_events.withColumn("_rn", F.row_number().over(order))
        .where(F.col("_rn") == 1)
        .withColumn(
            "_expiry_date",
            F.date_add(F.col("event_date"), F.col("validity_days")),
        )
        .withColumn(
            "_active",
            F.col("action").isin(*EVENT_TIME_ACTIONS)
            & F.col("validity_days").isNotNull()
            & (F.col("_expiry_date") >= cutoff),
        )
        .groupBy("customer_id")
        .agg(
            F.max(F.col("_active").cast("int")).alias("has_active_package"),
            F.max(F.when(F.col("_active"), F.col("_expiry_date"))).alias(
                "_active_package_expiry"
            ),
        )
    )
    base = _join_aggregate(base, latest_package_state).withColumn(
        "days_to_package_expiry",
        F.when(
            F.col("_active_package_expiry").isNull(),
            F.lit(-1),
        ).otherwise(F.datediff(F.col("_active_package_expiry"), cutoff)),
    ).drop("_active_package_expiry")

    offer_summary = offers.where(F.col("sent_date") < cutoff)
    offers_sent = offer_summary.groupBy("customer_id").agg(
        F.countDistinct("offer_id").alias("offers_sent"),
        F.max("sent_date").alias("_last_offer_date"),
    )
    accepted_offers = (
        fact_offer_events.where(
            (F.col("event_date") < cutoff) & (F.col("action") == "ACCEPTED")
        )
        .select("customer_id", "offer_id")
        .distinct()
        .join(
            offer_summary.select("customer_id", "offer_id").distinct(),
            ["customer_id", "offer_id"],
            "inner",
        )
        .groupBy("customer_id")
        .agg(F.countDistinct("offer_id").alias("offers_accepted"))
    )
    base = _join_aggregate(base, offers_sent)
    base = _join_aggregate(base, accepted_offers).withColumn(
        "days_since_last_offer",
        F.when(
            F.col("_last_offer_date").isNull(),
            F.lit(999),
        ).otherwise(F.datediff(cutoff, F.col("_last_offer_date"))),
    ).drop("_last_offer_date")

    window_start_ts = F.date_sub(cutoff, 30).cast("timestamp")
    cutoff_ts = cutoff.cast("timestamp")
    overlapping_outages = outages.where(
        (F.col("start_time") < cutoff_ts)
        & (
            F.coalesce(F.col("end_time"), cutoff_ts)
            > window_start_ts
        )
    ).withColumn(
        "_clipped_start", F.greatest(F.col("start_time"), window_start_ts)
    ).withColumn(
        "_clipped_end",
        F.least(F.coalesce(F.col("end_time"), cutoff_ts), cutoff_ts),
    )
    outage_agg = (
        overlapping_outages.join(
            profile.select(
                F.col("customer_id").alias("_customer_id"),
                F.col("home_tower_id").alias("_home_tower_id"),
            ),
            overlapping_outages["tower_id"] == F.col("_home_tower_id"),
            "inner",
        )
        .groupBy(F.col("_customer_id").alias("customer_id"))
        .agg(
            F.sum(
                (
                    F.unix_timestamp("_clipped_end")
                    - F.unix_timestamp("_clipped_start")
                )
                / 3600.0
            ).alias("outage_hours_30d"),
            F.countDistinct("outage_id").alias("outage_count_30d"),
        )
    )
    base = _join_aggregate(base, outage_agg)

    degraded = fact_tower_metrics.where(
        (F.col("event_date") >= day_30_start)
        & (F.col("event_date") < cutoff)
    )
    tower_agg = (
        degraded.join(
            profile.select(
                F.col("customer_id").alias("_customer_id"),
                F.col("home_tower_id").alias("_home_tower_id"),
            ),
            degraded["tower_id"] == F.col("_home_tower_id"),
            "inner",
        )
        .groupBy(F.col("_customer_id").alias("customer_id"))
        .agg(
            F.sum(
                F.when(
                    F.col("health").isin("DEGRADED", "CRITICAL"), 1
                ).otherwise(0)
            ).alias("_degraded_count"),
            F.count(F.lit(1)).alias("_reading_count"),
        )
        .withColumn(
            "degraded_share_30d",
            F.col("_degraded_count") / F.col("_reading_count"),
        )
        .drop("_degraded_count", "_reading_count")
    )
    base = _join_aggregate(base, tower_agg)

    numeric_features = [
        *(f"{measure}_{window}" for measure in USAGE_MEASURES for window in ("7d", "30d")),
        "active_days_30d",
        "active_days_7d",
        "usage_ratio_7d_30d",
        "usage_drop_ratio",
        "usage_last3d_vs_prev4d",
        "dropped_call_rate_7d",
        "recharge_count_30d",
        "recharge_amount_30d",
        "recharge_overdue_ratio",
        "balance_proxy",
        "spend_from_balance_since_balance_event",
        "balance_est",
        "purchases_count",
        "renewals",
        "offers_sent",
        "offers_accepted",
        "outage_hours_30d",
        "outage_count_30d",
        "degraded_share_30d",
        "tenure_days",
    ]
    base = base.withColumn(
        "recharge_count_30d",
        F.coalesce(F.col("recharge_count_30d"), F.lit(0)).cast("long"),
    )
    for column in numeric_features:
        base = base.withColumn(column, F.coalesce(F.col(column), F.lit(0)))
    base = (
        base.withColumn(
            "has_active_package",
            F.coalesce(F.col("has_active_package"), F.lit(0)).cast("int"),
        )
        .withColumn(
            "days_since_last_recharge",
            F.coalesce(F.col("days_since_last_recharge"), F.lit(999)).cast("int"),
        )
        .withColumn(
            "days_since_last_usage",
            F.coalesce(F.col("days_since_last_usage"), F.lit(999)).cast("int"),
        )
        .withColumn(
            "days_since_last_offer",
            F.coalesce(F.col("days_since_last_offer"), F.lit(999)).cast("int"),
        )
        .withColumn(
            "days_since_balance_event",
            F.coalesce(F.col("days_since_balance_event"), F.lit(999)).cast("int"),
        )
        .withColumn(
            "consecutive_zero_usage_days",
            F.coalesce(F.col("consecutive_zero_usage_days"), F.lit(999)).cast("int"),
        )
        .withColumn(
            "days_to_package_expiry",
            F.coalesce(F.col("days_to_package_expiry"), F.lit(-1)).cast("int"),
        )
        .withColumn(
            "low_balance_flag",
            F.coalesce(F.col("low_balance_flag"), F.lit(0)).cast("int"),
        )
        .withColumn(
            "never_recharged",
            F.coalesce(F.col("never_recharged"), F.lit(1)).cast("int"),
        )
        .withColumn(
            "zero_usage_7d",
            F.coalesce(F.col("zero_usage_7d"), F.lit(1)).cast("int"),
        )
        .withColumn(
            "dropped_calls_ratio_30d",
            F.coalesce(F.col("dropped_calls_30d"), F.lit(0))
            / F.greatest(
                F.coalesce(F.col("total_call_min_30d"), F.lit(0)),
                F.lit(1),
            ),
        )
    )
    for column in CATEGORICAL_FEATURES:
        base = base.withColumn(
            column,
            F.coalesce(F.col(column), F.lit("unknown")),
        )

    output_columns = [
        "customer_id",
        *(f"{measure}_{window}" for measure in USAGE_MEASURES for window in ("7d", "30d")),
        "usage_change_7d_pct",
        "active_days_7d",
        "active_days_30d",
        "days_since_last_usage",
        "zero_usage_7d",
        "usage_ratio_7d_30d",
        "usage_drop_ratio",
        "usage_last3d_vs_prev4d",
        "dropped_call_rate_7d",
        "consecutive_zero_usage_days",
        "recharge_count_30d",
        "recharge_amount_30d",
        "days_since_last_recharge",
        "recharge_overdue_ratio",
        "never_recharged",
        "dropped_calls_ratio_30d",
        "balance_proxy",
        "days_since_balance_event",
        "spend_from_balance_since_balance_event",
        "balance_est",
        "low_balance_flag",
        "purchases_count",
        "has_active_package",
        "days_to_package_expiry",
        "renewals",
        "offers_sent",
        "offers_accepted",
        "days_since_last_offer",
        "outage_hours_30d",
        "outage_count_30d",
        "degraded_share_30d",
        "tenure_days",
        *CATEGORICAL_FEATURES,
    ]
    return base.select(*output_columns)
