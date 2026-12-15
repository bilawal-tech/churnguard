import sys

import pytest

pytest.importorskip("pyspark")
pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason="Gold Spark tests run in WSL",
)

from datetime import date, timedelta

from pyspark.sql import functions as F

from gold.labels import (
    CUTOFF_DATES,
    active_customers_at_cutoff,
    build_churn_labels,
    eligible_cutoff_dates,
)
from silver.spark_session import build_spark


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-gold-labels",
        master_override="local[2]",
        shuffle_partitions_override=2,
    )
    yield session
    session.stop()


def test_cutoff_active_cohort_and_inclusive_label_window(spark):
    history = spark.createDataFrame(
        [
            ("C1", "ACTIVE", date(2026, 4, 1), date(2026, 8, 1)),
            ("C1", "CHURNED", date(2026, 8, 1), None),
            ("C2", "ACTIVE", date(2026, 4, 1), None),
            ("C2", "CHURNED", date(2026, 9, 26), None),
            ("C3", "ACTIVE", date(2026, 4, 1), date(2026, 7, 28)),
            ("C3", "CHURNED", date(2026, 7, 28), None),
            ("C4", "ACTIVE", date(2026, 7, 29), None),
        ],
        "customer_id string, status string, valid_from date, valid_to date",
    )
    active = active_customers_at_cutoff(history, "2026-07-28")
    labels = {
        row["customer_id"]: row["churned_60d"]
        for row in build_churn_labels(
            active, history, cutoff_date="2026-07-28"
        ).collect()
    }
    assert labels == {"C1": 1, "C2": 1}


def test_each_configured_cutoff_uses_its_own_active_cohort_and_label_window(spark):
    rows = []
    for index, cutoff_text in enumerate(CUTOFF_DATES):
        cutoff = date.fromisoformat(cutoff_text)
        prefix = f"C{index}"
        rows.extend(
            [
                (f"{prefix}_positive", "ACTIVE", cutoff - timedelta(days=100), cutoff + timedelta(days=60)),
                (f"{prefix}_positive", "CHURNED", cutoff + timedelta(days=60), None),
                (f"{prefix}_negative", "ACTIVE", cutoff - timedelta(days=100), None),
                (f"{prefix}_negative", "CHURNED", cutoff + timedelta(days=61), None),
                (f"{prefix}_inactive", "ACTIVE", cutoff - timedelta(days=100), cutoff),
                (f"{prefix}_future", "ACTIVE", cutoff + timedelta(days=1), None),
            ]
        )
    history = spark.createDataFrame(
        rows,
        "customer_id string, status string, valid_from date, valid_to date",
    )

    assert CUTOFF_DATES[:5] == (
        "2026-06-02",
        "2026-06-16",
        "2026-06-30",
        "2026-07-14",
        "2026-07-28",
    )
    assert len(CUTOFF_DATES) == 10
    assert CUTOFF_DATES[-5:] == (
        "2026-08-11",
        "2026-08-25",
        "2026-09-08",
        "2026-09-22",
        "2026-10-06",
    )
    assert eligible_cutoff_dates("2026-12-10") == CUTOFF_DATES
    assert eligible_cutoff_dates("2026-12-04") == CUTOFF_DATES[:-1]
    with pytest.raises(ValueError, match="no event_date"):
        eligible_cutoff_dates(None)
    for index, cutoff in enumerate(CUTOFF_DATES):
        prefix = f"C{index}"
        active = active_customers_at_cutoff(history, cutoff)
        if index == len(CUTOFF_DATES) - 1:
            unfiltered_ids = {
                row["customer_id"] for row in active.collect()
            }
            previous_prefix = f"C{index - 1}"
            assert {
                f"{previous_prefix}_positive",
                f"{previous_prefix}_negative",
            } < unfiltered_ids
        active = active.where(F.col("customer_id").startswith(prefix))
        assert {
            row["customer_id"] for row in active.collect()
        } == {f"{prefix}_positive", f"{prefix}_negative"}
        labels = {
            row["customer_id"]: row["churned_60d"]
            for row in build_churn_labels(
                active,
                history,
                cutoff_date=cutoff,
            ).collect()
        }
        assert labels == {
            f"{prefix}_positive": 1,
            f"{prefix}_negative": 0,
        }
