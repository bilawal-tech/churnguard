from __future__ import annotations

from pathlib import Path

import pandas as pd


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
) -> pd.DataFrame:
    paths = silver_table_paths(silver_dir, table)
    if not paths:
        raise FileNotFoundError(f"Silver table not found: {table}")
    frames = [
        pd.read_parquet(path, columns=list(columns) if columns else None)
        for path in paths
    ]
    result = pd.concat(frames, ignore_index=True, sort=False)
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
    return result.reset_index(drop=True)
