import sys
from datetime import date

import pytest

pytest.importorskip("pyspark")
pytestmark = pytest.mark.skipif(
    sys.platform == "win32",
    reason="Gold Spark tests run in WSL",
)

from gold.labels import CUTOFF_DATES, eligible_cutoff_dates
from gold.verify_gold import _active_customer_counts_by_cutoff


def test_base_and_incremental_latest_dates_enable_all_cutoffs():
    base_max_event_date = date(2026, 9, 27)
    incremental_max_event_date = date(2026, 12, 10)

    assert eligible_cutoff_dates(base_max_event_date) == CUTOFF_DATES[:5]
    assert eligible_cutoff_dates(
        max(base_max_event_date, incremental_max_event_date)
    ) == CUTOFF_DATES


def test_verifier_counts_every_gold_cutoff_without_spark(monkeypatch):
    counts = {
        "2026-10-06": 23,
        "2026-11-03": 19,
        "2026-07-28": 21,
    }
    visited = []

    class CountResult:
        def __init__(self, value):
            self.value = value

        def count(self):
            return self.value

    def active_customers(_history, cutoff):
        visited.append(cutoff)
        return CountResult(counts[cutoff])

    monkeypatch.setattr(
        "gold.verify_gold.active_customers_at_cutoff",
        active_customers,
    )

    actual_cutoffs = set(counts)
    cohort_counts = _active_customer_counts_by_cutoff(object(), actual_cutoffs)

    assert cohort_counts == counts
    assert visited == sorted(actual_cutoffs)
    assert sum(cohort_counts.values()) == 63
