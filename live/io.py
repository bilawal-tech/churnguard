from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds


def silver_table_paths(silver_dir: str | Path, table: str) -> list[Path]:
    root = Path(silver_dir)
    return [
        path
        for path in (root / table, root / "_incremental" / table)
        if path.exists()
    ]


def read_silver_parquet(
    silver_dir: str | Path,
    table: str,
    columns: list[str] | tuple[str, ...] | None = None,
    start_date: date | str | None = None,
    end_date: date | str | None = None,
) -> pd.DataFrame:
    paths = silver_table_paths(silver_dir, table)
    if not paths:
        raise FileNotFoundError(f"Silver table not found: {table}")

    datasets = [
        ds.dataset(str(path), format="parquet", partitioning="hive")
        for path in paths
    ]
    dataset = datasets[0] if len(datasets) == 1 else ds.dataset(datasets)
    selected_columns = list(columns) if columns is not None else dataset.schema.names
    scan_columns = list(selected_columns)
    if "event_id" in dataset.schema.names:
        scan_columns.extend(
            name
            for name in ("event_id", "ingest_time", "bronze_file")
            if name in dataset.schema.names and name not in scan_columns
        )

    filters = []
    if start_date is not None or end_date is not None:
        if "event_date" not in dataset.schema.names:
            raise ValueError(f"{table} has no event_date column or partition")
        event_date_type = dataset.schema.field("event_date").type
        if not (
            pa.types.is_string(event_date_type)
            or pa.types.is_large_string(event_date_type)
            or pa.types.is_date(event_date_type)
            or pa.types.is_timestamp(event_date_type)
        ):
            raise ValueError(
                f"{table}.event_date has unsupported type {event_date_type}"
            )

        def convert_date(value):
            parsed = value if isinstance(value, date) else date.fromisoformat(value)
            if pa.types.is_string(event_date_type) or pa.types.is_large_string(
                event_date_type
            ):
                return parsed.isoformat()
            if pa.types.is_timestamp(event_date_type):
                return datetime.combine(parsed, datetime.min.time())
            return parsed

        event_date = ds.field("event_date")
        if start_date is not None:
            filters.append(event_date >= convert_date(start_date))
        if end_date is not None:
            filters.append(event_date <= convert_date(end_date))

    filter_expression = None
    for expression in filters:
        filter_expression = (
            expression if filter_expression is None
            else filter_expression & expression
        )
    result = dataset.to_table(
        columns=scan_columns,
        filter=filter_expression,
    ).to_pandas()
    if "event_id" in result.columns:
        sort_columns = [
            column
            for column in ("ingest_time", "bronze_file")
            if column in result.columns
        ]
        if sort_columns:
            result = result.sort_values(
                sort_columns,
                ascending=True,
                na_position="last",
                kind="stable",
            )
        result = result.drop_duplicates("event_id", keep="first")
    return result.loc[:, selected_columns].reset_index(drop=True)
