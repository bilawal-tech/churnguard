import json

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import functions as F

from silver.common import write_table
from silver import run as silver_run
from silver.settings import SilverSettings
from silver.spark_session import build_spark


@pytest.fixture(scope="module")
def spark():
    session = build_spark(
        "test-silver-common",
        master_override="local[2]",
        shuffle_partitions_override=2,
    )
    yield session
    session.stop()


def _settings(root):
    return SilverSettings(
        project_root=root,
        bronze_dir=root / "bronze",
        silver_dir=root / "silver",
        rejects_dir=root / "silver" / "_rejects",
        dq_dir=root / "silver" / "_dq",
        manifest_dir=root / "silver" / "_manifest",
        logs_dir=root / "silver" / "_logs",
        s3_bucket="fixture",
        s3_region="fixture",
        s3_raw_prefix="raw",
    )


def test_incremental_customer_runner_enables_live_dq_mode(monkeypatch):
    seen = []
    monkeypatch.setattr(
        silver_run,
        "build_customers",
        lambda spark, settings, live_mode=False, max_event_date=None: (
            seen.append((live_mode, max_event_date)) or {}
        ),
    )

    silver_run._run_customers(
        None,
        None,
        since_date="2026-12-09",
        max_event_date="2026-12-10",
    )
    silver_run._run_customers(
        None,
        None,
        since_date=None,
        max_event_date="2026-12-10",
    )

    assert seen == [(True, "2026-12-10"), (False, None)]


def test_live_customer_events_allow_55_new_rows(spark, tmp_path):
    events = spark.range(29_567).select(
        F.col("id").cast("string").alias("event_id")
    )
    stats = {
        "started": 0,
        "bronze_rows": 29_800,
        "valid_rows": 29_800,
        "rejects": 0,
    }

    dq = write_table(
        events,
        _settings(tmp_path),
        "customer_events",
        stats,
        expected_distinct=29_512,
        live_mode=True,
    )

    assert dq["rows_out"] == 29_567
    assert dq["status"] == "PASS"
    assert not any("rows_out" in problem for problem in dq["problems"])


def test_live_small_sample_skips_dedup_range_check(spark, tmp_path):
    events = spark.range(57).select(
        F.col("id").cast("string").alias("event_id")
    )
    stats = {
        "started": 0,
        "bronze_rows": 57,
        "valid_rows": 57,
        "rejects": 0,
    }

    live_dq = write_table(
        events,
        _settings(tmp_path),
        "fact_lifecycle_events_live",
        stats,
        live_mode=True,
    )
    full_dq = write_table(
        events,
        _settings(tmp_path),
        "fact_lifecycle_events_full",
        stats,
    )

    assert live_dq["dedup_pct_check"] == "skipped: small sample"
    assert live_dq["status"] == "PASS"
    report = json.loads(
        (tmp_path / "silver" / "_dq" / "fact_lifecycle_events_live.json").read_text(
            encoding="utf-8"
        )
    )
    assert report["dedup_pct_check"] == "skipped: small sample"
    assert full_dq["status"] == "FAIL"
    assert "dedup_pct 0.0 0.2-3.0 ke bahar" in full_dq["problems"]
