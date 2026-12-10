from datetime import date
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from live.io import read_silver_parquet


def _write_partition(
    silver: Path,
    table: str,
    root: str,
    event_date_type: pa.DataType,
    event_date: str,
    event_id: str,
) -> None:
    dataset_root = silver / root / table
    partition = dataset_root / f"event_date={event_date}"
    partition.mkdir(parents=True)
    schema = pa.schema(
        [
            pa.field("event_id", pa.string()),
            pa.field("event_date", event_date_type),
            pa.field("value", pa.int64()),
        ]
    )
    pq.write_metadata(schema, dataset_root / "_common_metadata")
    pq.write_table(
        pa.table(
            {
                "event_id": pa.array([event_id], type=pa.string()),
                "value": pa.array([1], type=pa.int64()),
            }
        ),
        partition / "part-0.parquet",
    )


def _assert_both_dates(frame: pd.DataFrame) -> None:
    assert set(frame["event_id"]) == {"base", "incremental"}
    assert frame["event_date"].tolist() == [
        date(2026, 9, 28),
        date(2026, 9, 29),
    ]
    assert all(type(value) is date for value in frame["event_date"])


def test_read_silver_parquet_casts_string_incremental_dates(tmp_path):
    silver = tmp_path / "silver"
    _write_partition(
        silver,
        "fact_usage",
        "",
        pa.date32(),
        "2026-09-28",
        "base",
    )
    _write_partition(
        silver,
        "fact_usage",
        "_incremental",
        pa.string(),
        "2026-09-29",
        "incremental",
    )

    frame = read_silver_parquet(
        silver,
        "fact_usage",
        columns=["event_id", "event_date", "value"],
    )

    _assert_both_dates(frame)
    filtered = read_silver_parquet(
        silver,
        "fact_usage",
        columns=["event_id", "event_date", "value"],
        start_date="2026-09-29",
        end_date="2026-09-29",
    )
    assert filtered["event_id"].tolist() == ["incremental"]
    assert filtered["event_date"].tolist() == [date(2026, 9, 29)]


def test_read_silver_parquet_concatenates_date_partitions(tmp_path):
    silver = tmp_path / "silver"
    _write_partition(
        silver,
        "fact_tower_metrics",
        "",
        pa.date32(),
        "2026-09-28",
        "base",
    )
    _write_partition(
        silver,
        "fact_tower_metrics",
        "_incremental",
        pa.date32(),
        "2026-09-29",
        "incremental",
    )

    frame = read_silver_parquet(
        silver,
        "fact_tower_metrics",
        columns=["event_id", "event_date", "value"],
        start_date="2026-09-28",
        end_date="2026-09-29",
    )

    _assert_both_dates(frame)
