from __future__ import annotations

from datetime import date
import tempfile
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql.types import DateType, IntegerType, StringType, StructField, StructType

from silver.common import dedup_by_event_id, read_silver_table, write_table
from silver.settings import SilverSettings


FIXTURE_SCHEMA = StructType(
    [
        StructField("event_id", StringType(), False),
        StructField("event_date", DateType(), False),
        StructField("ingest_time", StringType(), True),
        StructField("bronze_file", StringType(), True),
        StructField("value", IntegerType(), False),
    ]
)


def verify_incremental_equality(spark: SparkSession, root: Path) -> None:
    rows = [
        ("base-1", date(2026, 9, 27), "2026-09-27T01:00:00Z", "base.gz", 10),
        ("base-2", date(2026, 9, 28), "2026-09-28T01:00:00Z", "base.gz", 20),
        ("range-1", date(2026, 9, 29), "2026-09-29T01:00:00Z", "new.gz", 30),
        ("range-1", date(2026, 9, 29), "2026-09-29T02:00:00Z", "dup.gz", 30),
        ("range-2", date(2026, 9, 30), "2026-09-30T01:00:00Z", "new.gz", 40),
        ("range-3", date(2026, 10, 1), "2026-10-01T01:00:00Z", "new.gz", 50),
    ]
    all_events = spark.createDataFrame(rows, FIXTURE_SCHEMA)
    full_result = dedup_by_event_id(all_events)

    incremental_dir = root / "incremental"
    settings = SilverSettings(
        project_root=root,
        bronze_dir=root / "bronze",
        silver_dir=incremental_dir,
        rejects_dir=incremental_dir / "_rejects",
        dq_dir=incremental_dir / "_dq",
        manifest_dir=incremental_dir / "_manifest",
        logs_dir=incremental_dir / "_logs",
        s3_bucket="fixture",
        s3_region="fixture",
        s3_raw_prefix="raw",
    )
    old = dedup_by_event_id(
        all_events.where("event_date <= DATE '2026-09-28'")
    )
    write_table(old, settings, "fact_fixture", {"started": 0})

    new = dedup_by_event_id(
        all_events.where(
            "event_date >= DATE '2026-09-29' AND event_date <= DATE '2026-10-01'"
        )
    )
    write_table(
        new,
        settings,
        "fact_fixture",
        {"started": 0},
        partition_by="event_date",
        incremental_since_date="2026-09-29",
    )

    incremental_result = read_silver_table(spark, settings, "fact_fixture")
    columns = ["event_id", "event_date", "value"]
    expected = sorted(tuple(row) for row in full_result.select(*columns).collect())
    actual = sorted(
        tuple(row) for row in incremental_result.select(*columns).collect()
    )
    incremental_dates = {
        path.name
        for path in (incremental_dir / "_incremental" / "fact_fixture").glob(
            "event_date=*"
        )
        if path.is_dir()
    }
    if incremental_dates != {
        "event_date=2026-09-29",
        "event_date=2026-09-30",
        "event_date=2026-10-01",
    }:
        raise AssertionError(
            f"Expected three inclusive incremental partitions, got {incremental_dates!r}"
        )
    outside_range = spark.createDataFrame(
        [
            (
                "outside-range",
                date(2026, 10, 3),
                "2026-10-03T01:00:00Z",
                "sentinel.gz",
                99,
            )
        ],
        FIXTURE_SCHEMA,
    )
    guard_table = "fact_partition_guard"
    write_table(
        outside_range,
        settings,
        guard_table,
        {"started": 0},
        partition_by="event_date",
        incremental_since_date="2026-10-03",
    )
    write_table(
        new,
        settings,
        guard_table,
        {"started": 0},
        partition_by="event_date",
        incremental_since_date="2026-09-29",
    )
    outside_partition = (
        incremental_dir
        / "_incremental"
        / guard_table
        / "event_date=2026-10-03"
    )
    preserved_rows = spark.read.parquet(str(outside_partition)).collect()
    if [(row["event_id"], row["value"]) for row in preserved_rows] != [
        ("outside-range", 99)
    ]:
        raise AssertionError(
            "An incremental write changed a pre-existing out-of-range partition"
        )
    if actual != expected:
        raise AssertionError(
            f"Incremental Silver result differs from full result: {actual!r} != {expected!r}"
        )


def main() -> int:
    with tempfile.TemporaryDirectory(prefix="churnguard-silver-check-") as directory:
        root = Path(directory)
        spark = (
            SparkSession.builder.master("local[1]")
            .appName("ChurnGuard-Incremental-Verification")
            .getOrCreate()
        )
        try:
            verify_incremental_equality(spark, root)
        finally:
            spark.stop()
    print("Incremental and full Silver fixture results match.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
