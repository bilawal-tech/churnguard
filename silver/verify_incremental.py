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
        ("old-1", date(2026, 9, 27), "2026-09-27T01:00:00Z", "old.gz", 10),
        ("old-2", date(2026, 9, 27), "2026-09-27T02:00:00Z", "old.gz", 20),
        ("new-1", date(2026, 9, 28), "2026-09-28T01:00:00Z", "new.gz", 30),
        ("new-1", date(2026, 9, 28), "2026-09-28T02:00:00Z", "dup.gz", 30),
        ("new-2", date(2026, 9, 29), "2026-09-29T01:00:00Z", "new.gz", 40),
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
        all_events.where("event_date < DATE '2026-09-28'")
    )
    write_table(old, settings, "fact_fixture", {"started": 0})

    new = dedup_by_event_id(
        all_events.where("event_date >= DATE '2026-09-28'")
    )
    write_table(
        new,
        settings,
        "fact_fixture",
        {"started": 0},
        partition_by="event_date",
        incremental_since_date="2026-09-28",
    )

    incremental_result = read_silver_table(spark, settings, "fact_fixture")
    columns = ["event_id", "event_date", "value"]
    expected = sorted(tuple(row) for row in full_result.select(*columns).collect())
    actual = sorted(
        tuple(row) for row in incremental_result.select(*columns).collect()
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
