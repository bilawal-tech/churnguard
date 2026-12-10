from __future__ import annotations
import json
import time
from datetime import date
from pathlib import Path
import shutil

from pyspark.sql import Column
from silver.settings import SIM_START_DATE, SIM_END_DATE

from pyspark.sql import DataFrame, SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType

from silver.settings import SilverSettings



def read_bronze_master(
    spark: SparkSession,
    settings: SilverSettings,
    master: str,
    schema: StructType,
) -> DataFrame:
    """Read all snapshots of one master with an explicit schema.

    Adds snapshot_date (from the folder name) and bronze_file (lineage).
    """
    path = settings.bronze_dir / "masters" / master / "snapshot_date=*" / f"{master}.jsonl.gz"
    df = spark.read.schema(schema).json(str(path))
    fp = F.col("_metadata.file_path")
    return df.withColumn(
        "snapshot_date",
        F.to_date(F.regexp_extract(fp, r"snapshot_date=(\d{4}-\d{2}-\d{2})", 1)),
    ).withColumn(
        "bronze_file",
        F.regexp_extract(fp, r"(snapshot_date=[^/]+/[^/]+)$", 1),
    )


def latest_snapshot(df: DataFrame, key: str) -> DataFrame:
    """Keep one row per key: the one from the newest snapshot_date."""
    w = Window.partitionBy(key).orderBy(F.col("snapshot_date").desc(), F.col("bronze_file").desc())
    return df.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") == 1).drop("_rn")


# Bronze verification se tay hui distinct event_id ginti
EXPECTED_DISTINCT = {
    "customer_events": 29_512,
    "profile_events": 29_515,
    "usage_events": 14_990_217,
    "recharge_events": 281_314,
    "package_events": 828_631,
    "offer_events": 680_139,
    "lifecycle_events": 8_295,
    "network_events": 292,
    "tower_metrics_events": 474_035,
}


def write_json(path: Path, payload: dict) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(json.dumps(payload, indent=2, default=str), encoding="utf-8")


def null_counts(df: DataFrame) -> dict[str, int]:
    row = df.select(
        [F.sum(F.col(c).isNull().cast("int")).alias(c) for c in df.columns]
    ).collect()[0].asDict()
    return {c: int(row[c] or 0) for c in df.columns}


def read_bronze_events(
    spark,
    settings,
    topic: str,
    schema: StructType,
    since_date: str | None = None,
    max_event_date: str | None = None,
    filter_max_event_date: bool = False,
) -> DataFrame:
    topic_dir = settings.bronze_dir / "events" / topic
    if since_date is None:
        paths = [str(topic_dir / "dt=*" / "*.jsonl.gz")]
    else:
        lower = date.fromisoformat(since_date)
        upper = date.fromisoformat(max_event_date) if max_event_date else None
        paths = [
            str(file_path)
            for partition in topic_dir.glob("dt=*")
            if partition.is_dir()
            and (partition_date := _partition_date(partition)) is not None
            and partition_date >= lower
            and (upper is None or partition_date <= upper)
            for file_path in partition.glob("*.jsonl.gz")
        ]
    if paths:
        df = spark.read.schema(schema).json(paths)
    else:
        return (
            spark.createDataFrame([], schema)
            .withColumn("bronze_file", F.lit(None).cast("string"))
            .withColumn("event_time", F.to_timestamp("event_time"))
            .withColumn("ingest_time", F.to_timestamp("ingest_time"))
        )
    events = (
        df.withColumn("bronze_file", F.regexp_extract(F.col("_metadata.file_path"), r"([^/]+)$", 1))
        .withColumn("event_time", F.to_timestamp("event_time"))
        .withColumn("ingest_time", F.to_timestamp("ingest_time"))
    )
    if filter_max_event_date and max_event_date is not None:
        events = events.where(
            F.col("event_time").isNull()
            | (
                F.to_date("event_time")
                <= F.lit(max_event_date).cast("date")
            )
        )
    return events


def common_reject_reason(max_event_date: str | None = None) -> Column:
    d = F.to_date("event_time")  # session timezone Asia/Karachi (PKT)
    latest = max_event_date or SIM_END_DATE
    return (
        F.when(F.col("event_id").isNull(), "event_id_null")
        .when(F.coalesce(F.col("schema_version") != "1.0", F.lit(True)), "bad_schema_version")
        .when(F.col("event_time").isNull(), "event_time_null")
        .when(
            (d < F.lit(SIM_START_DATE).cast("date")) | (d > F.lit(latest).cast("date")),
            "event_time_out_of_range",
        )
    )


def split_rejects(
    df: DataFrame,
    extra_reason: Column | None = None,
    max_event_date: str | None = None,
):
    reason = common_reject_reason(max_event_date)
    if extra_reason is not None:
        reason = F.coalesce(reason, extra_reason)
    flagged = df.withColumn("reject_reason", reason).cache()
    valid = flagged.where(F.col("reject_reason").isNull()).drop("reject_reason")
    rejects = flagged.where(F.col("reject_reason").isNotNull())
    return valid, rejects


def dedup_by_event_id(df: DataFrame) -> DataFrame:
    w = Window.partitionBy("event_id").orderBy(
        F.col("ingest_time").asc_nulls_last(), F.col("bronze_file").asc()
    )
    return df.withColumn("_rn", F.row_number().over(w)).where(F.col("_rn") == 1).drop("_rn")


def _partition_date(path: Path):
    try:
        return date.fromisoformat(path.name.split("=", 1)[1])
    except (IndexError, ValueError):
        return None


def clean_events(
    spark,
    settings,
    topic,
    schema,
    extra_reason=None,
    since_date: str | None = None,
    max_event_date: str | None = None,
    filter_max_event_date: bool = False,
):
    """Bronze padho, reject alag, dedup karo. Return (clean_df, stats)."""
    t0 = time.time()
    raw = read_bronze_events(
        spark,
        settings,
        topic,
        schema,
        since_date=since_date,
        max_event_date=max_event_date,
        filter_max_event_date=filter_max_event_date,
    )
    valid, rejects = split_rejects(raw, extra_reason, max_event_date)
    valid = valid.cache()
    valid_n = valid.count()
    rej_n = rejects.count()
    by_reason = {r["reject_reason"]: r["n"] for r in rejects.groupBy("reject_reason").agg(F.count("*").alias("n")).collect()}
    if rej_n > 0:
        rejects.write.mode("overwrite").parquet(str(settings.rejects_dir / topic))
    else:
        shutil.rmtree(settings.rejects_dir / topic, ignore_errors=True)
    clean = dedup_by_event_id(valid)
    bronze_dir = settings.bronze_dir / "events" / topic
    if since_date is None:
        bronze_files = list(bronze_dir.rglob("*.jsonl.gz"))
    else:
        bronze_files = [
            Path(path)
            for path in read_bronze_events_paths(
                bronze_dir, since_date, max_event_date
            )
        ]
    stats = {
        "started": t0,
        "bronze_files": len(bronze_files),
        "bronze_rows": valid_n + rej_n,
        "valid_rows": valid_n,
        "rejects": rej_n,
        "rejects_by_reason": by_reason,
    }
    return clean, stats


def write_table(
    df,
    settings,
    table,
    stats,
    expected_distinct=None,
    files=1,
    partition_by=None,
    incremental_since_date: str | None = None,
    live_mode: bool = False,
):
    """Silver table likho, DQ + manifest json likho. Return dq dict."""
    live_mode = live_mode or incremental_since_date is not None
    output = settings.silver_dir / table
    if incremental_since_date is not None:
        if not partition_by:
            raise ValueError(f"{table} must be partitioned for incremental writes")
        df = df.where(
            F.col(partition_by) >= F.lit(incremental_since_date).cast("date")
        )
        output = settings.silver_dir / "_incremental" / table
    df = df.cache()
    if partition_by:
        writer = df.repartition(F.col(partition_by)).write.mode("overwrite")
        if incremental_since_date is not None:
            writer = writer.option("partitionOverwriteMode", "dynamic")
        w = writer.partitionBy(partition_by)
    else:
        w = df.coalesce(files).write.mode("overwrite")
    w.parquet(str(output))
    rows_out = df.count()

    dq = dict(stats)
    dq.pop("started", None)
    if "valid_rows" in stats:
        removed = stats["valid_rows"] - rows_out
        dq["dedup_removed"] = removed
        dq["dedup_pct"] = round(100 * removed / max(stats["valid_rows"], 1), 3)
    dq["rows_out"] = rows_out
    dq["null_counts"] = null_counts(df)
    if "event_date" in df.columns:
        mm = df.agg(F.min("event_date").alias("a"), F.max("event_date").alias("b")).collect()[0]
        dq["min_event_date"], dq["max_event_date"] = mm["a"], mm["b"]

    problems = []
    if "dedup_pct" in dq:
        if live_mode and stats.get("bronze_rows", 0) < 1000:
            dq["dedup_pct_check"] = "skipped: small sample"
        elif not (0.2 <= dq["dedup_pct"] <= 3.0):
            problems.append(f"dedup_pct {dq['dedup_pct']} 0.2-3.0 ke bahar")
    if stats.get("bronze_rows") and 100 * stats["rejects"] / stats["bronze_rows"] > 0.5:
        problems.append("rejects 0.5% se zyada")
    if (
        incremental_since_date is None
        and expected_distinct is not None
        and stats.get("rejects") == 0
        and (
            rows_out < expected_distinct
            if live_mode
            else rows_out != expected_distinct
        )
    ):
        if live_mode:
            problems.append(
                f"rows_out {rows_out} < expected minimum {expected_distinct}"
            )
        else:
            problems.append(f"rows_out {rows_out} != expected {expected_distinct}")
    dq["problems"] = problems
    dq["status"] = "FAIL" if problems else "PASS"
    if incremental_since_date is not None:
        dq["incremental_since_date"] = incremental_since_date
        dq["rows_written"] = rows_out

    write_json(settings.dq_dir / f"{table}.json", dq)
    write_json(
        settings.manifest_dir / f"{table}.json",
        {
            "table": table,
            "bronze_files": stats.get("bronze_files"),
            "rows_in": stats.get("bronze_rows"),
            "rows_out": rows_out,
            "seconds": round(time.time() - stats.get("started", time.time()), 1),
        },
    )
    return dq


def read_bronze_events_paths(
    topic_dir: Path,
    since_date: str | None,
    max_event_date: str | None = None,
) -> list[str]:
    lower = date.fromisoformat(since_date) if since_date else None
    upper = date.fromisoformat(max_event_date) if max_event_date else None
    return [
        str(file_path)
        for partition in topic_dir.glob("dt=*")
        if partition.is_dir()
        and (partition_date := _partition_date(partition)) is not None
        and (lower is None or partition_date >= lower)
        and (upper is None or partition_date <= upper)
        for file_path in partition.glob("*.jsonl.gz")
    ]


def read_silver_table(spark, settings, table: str) -> DataFrame:
    paths = [
        path
        for path in (
            settings.silver_dir / table,
            settings.silver_dir / "_incremental" / table,
        )
        if path.exists()
    ]
    if not paths:
        raise FileNotFoundError(f"Silver table not found: {table}")
    frames = [
        spark.read.parquet(str(path))
        for path in paths
    ]
    combined = frames[0]
    for frame in frames[1:]:
        combined = combined.unionByName(frame, allowMissingColumns=True)
    frames = combined
    if "event_id" not in frames.columns:
        return frames
    w = Window.partitionBy("event_id").orderBy(
        F.col("ingest_time").asc_nulls_last(),
        F.col("bronze_file").asc_nulls_last(),
    )
    return frames.withColumn("_event_rank", F.row_number().over(w)).where(
        F.col("_event_rank") == 1
    ).drop("_event_rank")
def flag_known(df: DataFrame, dim: DataFrame, key: str, flag: str) -> DataFrame:
    k = dim.select(F.col(key).alias("_k")).distinct()
    j = df.join(F.broadcast(k), df[key] == k["_k"], "left")
    return j.withColumn(
        flag,
        F.when(F.col(key).isNull(), F.lit(None).cast("boolean")).otherwise(F.col("_k").isNotNull()),
    ).drop("_k")