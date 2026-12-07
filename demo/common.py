from __future__ import annotations

import json
import math
import shutil
from pathlib import Path
from typing import Any

import pandas as pd
from pandas.api import types as ptypes

TOWER_PARQUET_FILES = (
    "tower_status.parquet",
    "tower_alerts_combined.parquet",
    "tower_alert_report.parquet",
    "tower_alert_impact.parquet",
)
CUSTOMER_PARQUET_FILES = (
    "customer_overview.parquet",
    "churn_scores.parquet",
    "customer_daily_30d.parquet",
    "customer_journey.parquet",
    "customer_offers.parquet",
)
PARQUET_FILES = TOWER_PARQUET_FILES + CUSTOMER_PARQUET_FILES


def backup_dir(data_dir: Path) -> Path:
    return data_dir / "_demo_backup"


def state_path(data_dir: Path) -> Path:
    return backup_dir(data_dir) / "demo_state.json"


def parquet_path(data_dir: Path, filename: str) -> Path:
    return data_dir / filename


def read_parquet(data_dir: Path, filename: str) -> pd.DataFrame:
    path = parquet_path(data_dir, filename)
    if not path.exists():
        raise FileNotFoundError(f"Required parquet data not found: {path}")
    return pd.read_parquet(path)


def _remove_path(path: Path) -> None:
    if path.is_dir():
        shutil.rmtree(path)
    elif path.exists():
        path.unlink()


def _copy_path(source: Path, destination: Path) -> None:
    if source.is_dir():
        shutil.copytree(source, destination)
    else:
        shutil.copy2(source, destination)


def ensure_backup(
    data_dir: Path,
    required_files: tuple[str, ...] = TOWER_PARQUET_FILES,
) -> Path:
    destination_dir = backup_dir(data_dir)
    destination_dir.mkdir(parents=True, exist_ok=True)
    for filename in PARQUET_FILES:
        source = parquet_path(data_dir, filename)
        destination = destination_dir / filename
        if not source.exists():
            if filename in required_files:
                raise FileNotFoundError(f"Required parquet data not found: {source}")
            continue
        if not destination.exists():
            _copy_path(source, destination)
    return destination_dir


def write_parquet(frame: pd.DataFrame, path: Path) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.is_dir():
        staging = path.with_name(path.name + ".demo-tmp")
        previous = path.with_name(path.name + ".demo-old")
        _remove_path(staging)
        _remove_path(previous)
        staging.mkdir()
        try:
            frame.to_parquet(staging / "part-0.parquet", index=False)
            path.rename(previous)
            staging.rename(path)
        except Exception:
            if not path.exists() and previous.exists():
                previous.rename(path)
            raise
        _remove_path(previous)
        return

    temporary = path.with_name(path.name + ".demo-tmp")
    try:
        frame.to_parquet(temporary, index=False)
        temporary.replace(path)
    finally:
        if temporary.exists():
            temporary.unlink()


def restore_backups(data_dir: Path) -> None:
    source_dir = backup_dir(data_dir)
    for filename in PARQUET_FILES:
        source = source_dir / filename
        if source.exists():
            destination = parquet_path(data_dir, filename)
            _remove_path(destination)
            _copy_path(source, destination)


def _default_for_dtype(dtype: Any) -> Any:
    if ptypes.is_datetime64_any_dtype(dtype):
        return pd.NaT
    if ptypes.is_bool_dtype(dtype):
        return False
    if ptypes.is_integer_dtype(dtype):
        return 0
    if ptypes.is_float_dtype(dtype):
        return float("nan")
    return pd.NA


def append_records(frame: pd.DataFrame, records: list[dict[str, Any]]) -> pd.DataFrame:
    if not records:
        return frame
    dtypes = frame.dtypes.to_dict()
    normalized = []
    for record in records:
        normalized.append(
            {
                column: record.get(column, _default_for_dtype(dtype))
                for column, dtype in dtypes.items()
            }
        )
    added = pd.DataFrame(normalized, columns=frame.columns)
    for column, dtype in dtypes.items():
        added[column] = added[column].astype(dtype)
    result = pd.concat([frame, added], ignore_index=True)
    return result.astype(dtypes)


def restore_dtypes(frame: pd.DataFrame, original: pd.DataFrame) -> pd.DataFrame:
    if list(frame.columns) != list(original.columns):
        raise ValueError("Parquet columns changed while preparing the demo data")
    return frame.astype(original.dtypes.to_dict())


def as_date_string(value: Any) -> str:
    if pd.isna(value):
        raise ValueError("Tower status is missing as_of_date")
    return pd.Timestamp(value).date().isoformat()


def write_state(data_dir: Path, tower_id: str, alert_id: str) -> None:
    path = state_path(data_dir)
    state = {"towers": []}
    if path.exists():
        with path.open(encoding="utf-8") as file:
            state = json.load(file)
    towers = state.get("towers", [])
    entries = {item["alert_id"]: item for item in towers if "alert_id" in item}
    entries[alert_id] = {"tower_id": tower_id, "alert_id": alert_id}
    ordered = list(entries.values())
    state.update(
        {
            "tower_id": tower_id,
            "alert_id": alert_id,
            "alert_ids": [item["alert_id"] for item in ordered],
            "towers": ordered,
        }
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w", encoding="utf-8") as file:
        json.dump(state, file, indent=2)
        file.write("\n")
    temporary.replace(path)


def write_customer_state(
    data_dir: Path,
    customer_id: str,
    silent_days: int | None = None,
) -> None:
    path = state_path(data_dir)
    state = read_state(data_dir)
    customer_ids = list(dict.fromkeys(state.get("customer_ids", [])))
    if customer_id not in customer_ids:
        customer_ids.append(customer_id)
    state["customer_id"] = customer_id
    state["customer_ids"] = customer_ids
    if silent_days is not None:
        state["silent_days"] = silent_days
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    with temporary.open("w", encoding="utf-8") as file:
        json.dump(state, file, indent=2)
        file.write("\n")
    temporary.replace(path)


def read_state(data_dir: Path) -> dict[str, Any]:
    path = state_path(data_dir)
    if not path.exists():
        return {}
    with path.open(encoding="utf-8") as file:
        return json.load(file)


def affected_customer_estimate(served_customers: Any) -> int:
    if pd.isna(served_customers):
        return 0
    return math.ceil(max(0, float(served_customers)) * 0.1)
