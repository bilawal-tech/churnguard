import pytest

pytest.importorskip("pyspark")

import gzip
import json
from datetime import datetime

from silver.common import dedup_by_event_id, split_rejects
from silver.spark_session import build_spark
from silver.tables.customers import build_customers, build_dim_customer, impute_city
from silver.settings import SilverSettings


@pytest.fixture(scope="module")
def spark():
    s = build_spark("test-silver-customers", master_override="local[2]", shuffle_partitions_override=2)
    yield s
    s.stop()


def _ev(spark, rows, cols):
    return spark.createDataFrame(rows, cols)


def test_dedup_keeps_earliest_ingest(spark):
    df = _ev(
        spark,
        [("e1", datetime(2026, 11, 2), "b2", 2), ("e1", datetime(2026, 11, 1), "b1", 1), ("e2", datetime(2026, 11, 1), "b1", 3)],
        "event_id string, ingest_time timestamp, bronze_file string, v int",
    )
    out = {r["event_id"]: r["v"] for r in dedup_by_event_id(df).collect()}
    assert out == {"e1": 1, "e2": 3}


def test_split_rejects_reasons(spark):
    t = datetime(2026, 5, 1)
    df = _ev(
        spark,
        [
            (None, t, "1.0"),
            ("a", t, "2.0"),
            ("b", None, "1.0"),
            ("c", datetime(2027, 1, 1), "1.0"),
            ("d", t, "1.0"),
        ],
        "event_id string, event_time timestamp, schema_version string",
    )
    valid, rejects = split_rejects(df)
    assert [r["event_id"] for r in valid.collect()] == ["d"]
    reasons = {r["reject_reason"] for r in rejects.collect()}
    assert reasons == {"event_id_null", "bad_schema_version", "event_time_null", "event_time_out_of_range"}


def test_impute_city_from_tower(spark):
    cust = _ev(spark, [("C1", None, "T1"), ("C2", "Lahore", "T9"), ("C3", None, None)],
               "customer_id string, city string, home_tower_id string")
    towers = _ev(spark, [("T1", "Karachi")], "tower_id string, city string")
    rows = {r["customer_id"]: r for r in impute_city(cust, towers).collect()}
    assert rows["C1"]["city"] == "Karachi" and rows["C1"]["city_imputed"] is True
    assert rows["C2"]["city"] == "Lahore" and rows["C2"]["tower_known"] is False
    assert rows["C3"]["city"] is None and rows["C3"]["tower_known"] is None


def test_dim_customer_keeps_profile_only_and_latest_profile(spark):
    t = datetime(2026, 4, 1)
    cust = _ev(
        spark,
        [("C1", "e1", t, None, "Lahore", False, "prepaid", "retailer", "smartphone_android", 80.0, "T1", True)],
        "customer_id string, event_id string, event_time timestamp, signup_date date, city string, "
        "city_imputed boolean, segment string, acquisition_channel string, device_type string, "
        "initial_balance double, home_tower_id string, tower_known boolean",
    ).withColumn("region", cust_region := __import__("pyspark.sql.functions", fromlist=["lit"]).lit("Lahore"))
    prof = _ev(
        spark,
        [("C1", "p1", t, 1, "18-24", "male", "x", "y", "Urdu", "low"),
         ("C1", "p2", t, 2, "25-34", "male", "x", "y", "Urdu", "mid"),
         ("C2", "p3", t, 1, "35-44", "female", "x", "y", "Urdu", "high")],
        "customer_id string, event_id string, event_time timestamp, profile_version int, age_band string, "
        "gender string, phone_masked string, cnic_masked string, language_pref string, arpu_band string",
    )
    rows = {r["customer_id"]: r for r in build_dim_customer(cust, prof).collect()}
    assert set(rows) == {"C1", "C2"}
    assert rows["C1"]["age_band"] == "25-34"
    assert rows["C2"]["has_customer_event"] is False and rows["C2"]["has_profile"] is True


def _write_bronze_events(settings, topic, rows_by_partition):
    for partition_date, rows in rows_by_partition.items():
        path = (
            settings.bronze_dir
            / "events"
            / topic
            / f"dt={partition_date}"
            / "part-0.jsonl.gz"
        )
        path.parent.mkdir(parents=True, exist_ok=True)
        with gzip.open(path, "wt", encoding="utf-8") as output:
            for row in rows:
                output.write(json.dumps(row) + "\n")


def _customer_event(event_id, customer_id, event_time):
    return {
        "event_id": event_id,
        "event_time": event_time,
        "schema_version": "1.0",
        "source": "fixture",
        "ingest_time": event_time,
        "customer_id": customer_id,
        "signup_date": event_time[:10],
        "region": "R1",
        "city": "Lahore",
        "segment": "prepaid",
        "acquisition_channel": "retailer",
        "device_type": "smartphone_android",
        "initial_balance": 100.0,
        "home_tower_id": "T1",
    }


def _profile_event(event_id, customer_id, event_time):
    return {
        "event_id": event_id,
        "event_time": event_time,
        "schema_version": "1.0",
        "source": "fixture",
        "ingest_time": event_time,
        "customer_id": customer_id,
        "profile_version": 1,
        "age_band": "25-34",
        "gender": "unknown",
        "phone_masked": "xxx",
        "cnic_masked": "xxx",
        "language_pref": "Urdu",
        "arpu_band": "mid",
    }


def _customer_settings(tmp_path):
    silver = tmp_path / "silver"
    return SilverSettings(
        project_root=tmp_path,
        bronze_dir=tmp_path / "bronze",
        silver_dir=silver,
        rejects_dir=silver / "_rejects",
        dq_dir=silver / "_dq",
        manifest_dir=silver / "_manifest",
        logs_dir=silver / "_logs",
        s3_bucket="fixture",
        s3_region="fixture",
        s3_raw_prefix="raw",
    )


def test_incremental_customer_and_profile_events_honor_max_event_date(
    tmp_path, spark
):
    settings = _customer_settings(tmp_path)
    spark.createDataFrame(
        [("T1", "Lahore")], "tower_id string, city string"
    ).write.parquet(str(settings.silver_dir / "dim_tower"))
    _write_bronze_events(
        settings,
        "customer_events",
        {
            "2026-09-26": [
                _customer_event("c1", "C1", "2026-09-26 10:00:00")
            ],
            "2026-09-27": [
                _customer_event("c2", "C2", "2026-09-27 10:00:00"),
                _customer_event(
                    "c-after-in-partition",
                    "C4",
                    "2026-09-28 10:00:00",
                ),
            ],
            "2026-09-28": [
                _customer_event("c3", "C3", "2026-09-28 11:00:00")
            ],
        },
    )
    _write_bronze_events(
        settings,
        "profile_events",
        {
            "2026-09-26": [
                _profile_event("p1", "C1", "2026-09-26 10:00:00")
            ],
            "2026-09-27": [
                _profile_event("p2", "C2", "2026-09-27 10:00:00"),
                _profile_event(
                    "p-after-in-partition",
                    "C4",
                    "2026-09-28 10:00:00",
                ),
            ],
            "2026-09-28": [
                _profile_event("p3", "C3", "2026-09-28 11:00:00")
            ],
        },
    )

    build_customers(
        spark,
        settings,
        live_mode=True,
        max_event_date="2026-09-27",
    )

    customer_ids = {
        row["event_id"]
        for row in spark.read.parquet(
            str(settings.silver_dir / "customer_events")
        ).select("event_id").collect()
    }
    profile_ids = {
        row["event_id"]
        for row in spark.read.parquet(
            str(settings.silver_dir / "profile_events")
        ).select("event_id").collect()
    }
    dimension_ids = {
        row["customer_id"]
        for row in spark.read.parquet(
            str(settings.silver_dir / "dim_customer")
        ).select("customer_id").collect()
    }
    assert customer_ids == {"c1", "c2"}
    assert profile_ids == {"p1", "p2"}
    assert dimension_ids == {"C1", "C2"}

    build_customers(
        spark,
        settings,
        live_mode=False,
        max_event_date="2026-09-27",
    )
    unbounded_customer_ids = {
        row["event_id"]
        for row in spark.read.parquet(
            str(settings.silver_dir / "customer_events")
        ).select("event_id").collect()
    }
    assert unbounded_customer_ids == {
        "c1",
        "c2",
        "c3",
        "c-after-in-partition",
    }