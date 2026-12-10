from __future__ import annotations

from datetime import date, datetime
from pathlib import Path

import pandas as pd
import pyarrow as pa
import pyarrow.dataset as ds


def _as_date(value: date | str) -> date:
    if isinstance(value, datetime):
        return value.date()
    return value if isinstance(value, date) else date.fromisoformat(value)


def _normalize_table(
    table: pa.Table,
    schema: pa.Schema,
) -> pa.Table:
    arrays = []
    for field in schema:
        if field.name not in table.column_names:
            arrays.append(pa.nulls(table.num_rows, type=field.type))
            continue
        column = table[field.name]
        if column.type != field.type:
            column = column.cast(field.type)
        arrays.append(column)
    return pa.Table.from_arrays(arrays, schema=schema)


def _date_filter_value(value: date | str, data_type: pa.DataType):
    parsed = _as_date(value)
    if pa.types.is_string(data_type) or pa.types.is_large_string(data_type):
        parsed = parsed.isoformat()
    elif pa.types.is_timestamp(data_type):
        parsed = datetime.combine(parsed, datetime.min.time())
    return pa.scalar(parsed, type=data_type)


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
    available_columns = list(
        dict.fromkeys(
            name for dataset in datasets for name in dataset.schema.names
        )
    )
    selected_columns = (
        list(columns) if columns is not None else available_columns.copy()
    )
    missing_columns = set(selected_columns).difference(available_columns)
    if missing_columns:
        raise ValueError(
            f"{table} is missing columns: {sorted(missing_columns)}"
        )
    scan_columns = list(selected_columns)
    if "event_id" in available_columns:
        scan_columns.extend(
            name
            for name in ("event_id", "ingest_time", "bronze_file")
            if name in available_columns and name not in scan_columns
        )

    if start_date is not None or end_date is not None:
        if "event_date" not in available_columns:
            raise ValueError(f"{table} has no event_date column or partition")
    if "event_date" in available_columns:
        for dataset in datasets:
            if "event_date" not in dataset.schema.names:
                continue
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

    if (
        (start_date is not None or end_date is not None)
        and "event_date" not in scan_columns
    ):
        scan_columns.append("event_date")

    target_fields = []
    for name in scan_columns:
        source_field = next(
            dataset.schema.field(name)
            for dataset in datasets
            if name in dataset.schema.names
        )
        field_type = pa.date32() if name == "event_date" else source_field.type
        target_fields.append(
            pa.field(
                name,
                field_type,
                nullable=True,
                metadata=source_field.metadata,
            )
        )
    target_schema = pa.schema(target_fields)

    tables = []
    for dataset in datasets:
        source_columns = [
            name for name in scan_columns if name in dataset.schema.names
        ]
        filter_expression = None
        if start_date is not None or end_date is not None:
            if "event_date" not in dataset.schema.names:
                table_data = pa.Table.from_batches(
                    [],
                    schema=dataset.schema.select(source_columns),
                )
                tables.append(_normalize_table(table_data, target_schema))
                continue
            event_date = ds.field("event_date")
            event_date_type = dataset.schema.field("event_date").type
            if start_date is not None:
                filter_expression = event_date >= _date_filter_value(
                    start_date,
                    event_date_type,
                )
            if end_date is not None:
                upper_bound = event_date <= _date_filter_value(
                    end_date,
                    event_date_type,
                )
                filter_expression = (
                    upper_bound
                    if filter_expression is None
                    else filter_expression & upper_bound
                )
        table_data = dataset.to_table(
            columns=source_columns,
            filter=filter_expression,
        )
        tables.append(_normalize_table(table_data, target_schema))

    combined = pa.concat_tables(tables)
    result = combined.to_pandas()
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
