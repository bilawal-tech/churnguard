from datetime import date
import sys

import pytest

pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason="Offers analysis Spark tests run in WSL",
)
pytest.importorskip("pyspark")

from offers_analysis.run import (
    add_ui_compatibility_rows,
    build_offer_metrics,
    summarize_segments,
)
from silver.spark_session import build_spark


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-offers-analysis",
        master_override="local[2]",
        shuffle_partitions_override=2,
    )
    yield session
    session.stop()


def _offer_frames(spark):
    offers = spark.createDataFrame(
        [
            ("O1", "C1", "DATA", "usage", "treatment", "ACCEPTED", date(2026, 1, 1)),
            ("O2", "C2", "DATA", "usage", "control", "HELD", date(2026, 1, 1)),
            ("O3", "C3", "DATA", "usage", "treatment", "EXPIRED", date(2026, 1, 3)),
        ],
        "offer_id string, customer_id string, offer_type string, trigger_rule string, "
        "`group` string, final_action string, sent_date date",
    )
    recharge = spark.createDataFrame(
        [
            ("C1", date(2026, 1, 2), 100),
            ("C1", date(2026, 1, 8), 50),
            ("C1", date(2026, 1, 9), 1000),
            ("C2", date(2026, 1, 2), 30),
        ],
        "customer_id string, event_date date, amount_pkr int",
    )
    usage = spark.createDataFrame(
        [
            ("C1", date(2026, 1, 15), 10.0),
            ("C1", date(2026, 1, 16), 200.0),
            ("C2", date(2026, 1, 15), 5.0),
        ],
        "customer_id string, event_date date, total_spend double",
    )
    history = spark.createDataFrame(
        [
            ("C1", "CHURNED", date(2026, 1, 31)),
            ("C2", "CHURNED", date(2026, 2, 1)),
        ],
        "customer_id string, status string, valid_from date",
    )
    return offers, recharge, usage, history


def test_offer_metrics_use_post_index_windows_and_exclude_incomplete_rows(spark):
    offers, recharge, usage, history = _offer_frames(spark)
    metrics = build_offer_metrics(offers, recharge, usage, history, date(2026, 2, 1))
    rows = {row["offer_id"]: row for row in metrics.collect()}

    assert set(rows) == {"O1", "O2"}
    assert rows["O1"]["recharge_amount_7d"] == 150
    assert rows["O1"]["spend_14d"] == 10.0
    assert rows["O1"]["churned_30d"] == 1
    assert rows["O2"]["recharge_amount_7d"] == 30
    assert rows["O2"]["spend_14d"] == 5.0
    assert rows["O2"]["churned_30d"] == 0


def test_segment_summary_reports_acceptance_uplift_and_normal_ci(spark):
    offers, recharge, usage, history = _offer_frames(spark)
    rows = [
        ("O1", "DATA", "usage", "treatment", "ACCEPTED", date(2026, 1, 1), 10.0, 6.0, 1),
        ("O2", "DATA", "usage", "treatment", "EXPIRED", date(2026, 1, 1), 20.0, 8.0, 0),
        ("O3", "DATA", "usage", "control", "HELD", date(2026, 1, 1), 4.0, 2.0, 0),
        ("O4", "DATA", "usage", "control", "HELD", date(2026, 1, 1), 6.0, 4.0, 0),
    ]
    synthetic = spark.createDataFrame(
        rows,
        "offer_id string, offer_type string, trigger_rule string, `group` string, "
        "final_action string, sent_date date, recharge_amount_7d double, "
        "spend_14d double, churned_30d int",
    )
    result = summarize_segments(synthetic, ["offer_type", "trigger_rule"]).first()
    assert result["n_treatment"] == 2
    assert result["n_control"] == 2
    assert result["acceptance_rate"] == 0.5
    assert result["uplift_recharge_amount_7d"] == 10.0
    assert result["ci_recharge_amount_7d_low"] < 10.0
    assert result["ci_recharge_amount_7d_high"] > 10.0


def test_ui_summary_keeps_existing_dashboard_columns(spark):
    offers, _, _, _ = _offer_frames(spark)
    analysis_summary = spark.createDataFrame(
        [("DATA", "usage", 1, 1, 1.0)],
        "offer_type string, trigger_rule string, n_treatment int, n_control int, "
        "acceptance_rate double",
    )
    combined = add_ui_compatibility_rows(analysis_summary, offers)
    assert {"offer_type", "trigger_rule", "n_treatment", "n_control", "acceptance_rate",
            "group", "final_action", "n"}.issubset(combined.columns)
    assert combined.where(
        (combined["group"] == "control") & (combined["final_action"] == "HELD")
    ).count() == 1
