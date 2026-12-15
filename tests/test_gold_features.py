import sys

import pytest

pytest.importorskip("pyspark")
pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason="Gold Spark tests run in WSL",
)

from datetime import date, datetime

from gold.features import build_churn_features
from silver.spark_session import build_spark


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-gold-features",
        master_override="local[2]",
        shuffle_partitions_override=2,
    )
    yield session
    session.stop()


def test_features_use_only_pre_cutoff_data_and_default_missing_values(spark):
    active = spark.createDataFrame([("C1",), ("C2",)], "customer_id string")
    dim = spark.createDataFrame(
        [
            ("C1", "T1", date(2026, 4, 1), "prepaid", "low", "phone", "adult", "A"),
            ("C2", None, None, "postpaid", None, None, None, None),
        ],
        "customer_id string, home_tower_id string, signup_date date, segment string, "
        "arpu_band string, device_type string, age_band string, city string",
    )
    profiles = spark.createDataFrame(
        [
            (
                "P1",
                "C1",
                1,
                datetime(2026, 7, 27, 12, 0),
                date(2026, 7, 27),
                "adult",
                "low",
            ),
            (
                "P2",
                "C1",
                2,
                datetime(2026, 7, 28, 12, 0),
                date(2026, 7, 28),
                "senior",
                "high",
            ),
            (
                "P3",
                "C2",
                1,
                datetime(2026, 4, 1, 12, 0),
                date(2026, 4, 1),
                None,
                None,
            ),
        ],
        "event_id string, customer_id string, profile_version int, event_time timestamp, "
        "event_date date, age_band string, arpu_band string",
    )
    usage = spark.createDataFrame(
        [
            (
                "C1",
                date(2026, 7, 27),
                datetime(2026, 7, 27, 6, 0),
                "U1",
                10.0,
                5,
                2,
                20.0,
                1,
                130.0,
            ),
            (
                "C1",
                date(2026, 7, 20),
                datetime(2026, 7, 20, 12, 0),
                "U2",
                8.0,
                4,
                1,
                10.0,
                0,
                5.0,
            ),
            (
                "C1",
                date(2026, 7, 24),
                datetime(2026, 7, 24, 12, 0),
                "U4",
                4.0,
                2,
                2,
                8.0,
                0,
                5.0,
            ),
            (
                "C1",
                date(2026, 7, 28),
                datetime(2026, 7, 28, 12, 0),
                "U3",
                100.0,
                50,
                20,
                200.0,
                10,
                500.0,
            ),
        ],
        "customer_id string, event_date date, event_time timestamp, event_id string, "
        "total_data_mb double, total_call_min int, sms_count int, total_spend double, "
        "dropped_calls int, spend_from_balance double",
    )
    recharge = spark.createDataFrame(
        [
            (
                "C1",
                date(2026, 7, 27),
                datetime(2026, 7, 27, 5, 0),
                "R1",
                100,
                100.0,
            )
        ],
        "customer_id string, event_date date, event_time timestamp, event_id string, "
        "amount_pkr int, balance_after double",
    )
    package_events = spark.createDataFrame(
        [
            (
                "E1",
                "C1",
                "S1",
                date(2026, 7, 20),
                datetime(2026, 7, 20, 12, 0),
                "PURCHASE",
                10,
                80.0,
            ),
            (
                "E2",
                "C1",
                "S1",
                date(2026, 7, 28),
                datetime(2026, 7, 28, 12, 0),
                "EXPIRE",
                10,
                0.0,
            ),
        ],
        "event_id string, customer_id string, subscription_id string, event_date date, "
        "event_time timestamp, action string, validity_days int, balance_after double",
    )
    offers = spark.createDataFrame([], "customer_id string, offer_id string, sent_date date")
    offer_events = spark.createDataFrame(
        [], "customer_id string, offer_id string, event_date date, action string"
    )
    outages = spark.createDataFrame(
        [], "tower_id string, outage_id string, start_time timestamp, end_time timestamp"
    )
    metrics = spark.createDataFrame(
        [], "tower_id string, event_date date, health string"
    )

    feature_frame = build_churn_features(
        active,
        dim,
        profiles,
        usage,
        recharge,
        package_events,
        offers,
        offer_events,
        outages,
        metrics,
        cutoff_date="2026-07-28",
    )
    rows = {
        row["customer_id"]: row
        for row in feature_frame.collect()
    }
    assert rows["C1"]["total_data_mb_7d"] == 14.0
    assert rows["C1"]["total_data_mb_30d"] == 22.0
    assert rows["C1"]["usage_change_7d_pct"] == 300.0
    assert rows["C1"]["active_days_7d"] == 2
    assert rows["C1"]["days_since_last_usage"] == 1
    assert rows["C1"]["zero_usage_7d"] == 0
    assert rows["C1"]["usage_ratio_7d_30d"] == pytest.approx(750 / 266)
    assert rows["C1"]["recharge_count_30d"] == 1
    assert rows["C1"]["never_recharged"] == 0
    assert rows["C1"]["dropped_calls_ratio_30d"] == pytest.approx(1 / 11)
    assert rows["C1"]["has_active_package"] == 1
    assert rows["C1"]["days_since_last_recharge"] == 1
    assert rows["C1"]["usage_drop_ratio"] == 3.0
    assert rows["C1"]["usage_last3d_vs_prev4d"] == pytest.approx(17 / 6)
    assert rows["C1"]["dropped_call_rate_7d"] == pytest.approx(3 / 7)
    assert rows["C1"]["consecutive_zero_usage_days"] == 0
    assert rows["C1"]["recharge_overdue_ratio"] == 1.0
    assert rows["C1"]["balance_proxy"] == 100.0
    assert rows["C1"]["days_since_balance_event"] == 1
    assert rows["C1"]["spend_from_balance_since_balance_event"] == 130.0
    assert rows["C1"]["balance_est"] == 0.0
    assert rows["C1"]["low_balance_flag"] == 1
    assert rows["C1"]["days_to_package_expiry"] == 2
    assert rows["C1"]["arpu_band"] == "low"
    assert rows["C1"]["age_band"] == "adult"
    assert rows["C2"]["total_data_mb_30d"] == 0.0
    assert rows["C2"]["active_days_7d"] == 0
    assert rows["C2"]["days_since_last_usage"] == 999
    assert rows["C2"]["zero_usage_7d"] == 1
    assert rows["C2"]["usage_ratio_7d_30d"] == 0.0
    assert rows["C2"]["usage_drop_ratio"] == 0.0
    assert rows["C2"]["usage_last3d_vs_prev4d"] == 0.0
    assert rows["C2"]["dropped_call_rate_7d"] == 0.0
    assert rows["C2"]["never_recharged"] == 1
    assert rows["C2"]["recharge_overdue_ratio"] == 0.0
    assert rows["C2"]["dropped_calls_ratio_30d"] == 0.0
    assert rows["C2"]["days_since_last_recharge"] == 999
    assert rows["C2"]["segment"] == "postpaid"
    assert rows["C2"]["device_type"] == "unknown"
    assert rows["C2"]["balance_proxy"] == 0.0
    assert rows["C2"]["days_since_balance_event"] == 0
    assert rows["C2"]["spend_from_balance_since_balance_event"] == 0.0
    assert rows["C2"]["balance_est"] == 0.0
    assert rows["C2"]["low_balance_flag"] == 0
    assert rows["C2"]["days_to_package_expiry"] == -1
    assert rows["C2"]["consecutive_zero_usage_days"] == 999

    forbidden = {
        "churn_reason",
        "at_risk",
        "inactivity_days",
        "transition_date",
        "status",
    }
    assert forbidden.isdisjoint(feature_frame.columns)
    assert rows["C1"]["customer_id"] == "C1"
