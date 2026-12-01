from __future__ import annotations

import json
import math
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import streamlit as st

from ui.settings import PARQUET_FILES, UI_DATA_DIR

TOWER_STATUSES = ("WORKING", "ALERT_LOW", "ALERT_MEDIUM", "ALERT_HIGH", "DOWN")
CACHE_SECONDS = 300


@st.cache_data(ttl=CACHE_SECONDS, show_spinner=False)
def load_parquet(
    table_name: str,
    data_dir: str | Path = UI_DATA_DIR,
    *,
    columns: tuple[str, ...] | None = None,
    filters: tuple[tuple[str, str, Any], ...] | None = None,
) -> pd.DataFrame:
    """Load a configured UI parquet file; a missing output is an empty frame.

    columns: sirf yeh columns parho. filters: jaise (("customer_id", "==", "C0000001"),).
    """
    try:
        filename = PARQUET_FILES[table_name]
    except KeyError as exc:
        raise ValueError(f"Unknown UI data table: {table_name}") from exc

    path = Path(data_dir) / filename
    if not path.exists():
        return pd.DataFrame()
    return pd.read_parquet(
        path,
        columns=list(columns) if columns else None,
        filters=[tuple(item) for item in filters] if filters else None,
    )


def load_customer_rows(table_name: str, customer_id: str) -> pd.DataFrame:
    """Ek customer ki rows (bari customer_* tables poori nahi parhni parti)."""
    return load_parquet(
        table_name,
        filters=(("customer_id", "==", customer_id),),
    )


@st.cache_data(ttl=CACHE_SECONDS, show_spinner=False)
def load_json(
    filename: str,
    data_dir: str | Path = UI_DATA_DIR,
) -> dict[str, Any] | None:
    path = Path(data_dir) / filename
    if not path.is_file():
        return None
    with path.open(encoding="utf-8") as source:
        payload = json.load(source)
    if not isinstance(payload, dict):
        raise ValueError(f"Expected a JSON object in {path.name}")
    return payload


@st.cache_data(ttl=CACHE_SECONDS, show_spinner=False)
def load_csv(
    filename: str,
    data_dir: str | Path = UI_DATA_DIR,
) -> pd.DataFrame:
    path = Path(data_dir) / filename
    if not path.is_file():
        return pd.DataFrame()
    return pd.read_csv(path)


def rank_zone(customers: pd.DataFrame) -> pd.DataFrame:
    result = customers.copy()
    status = (
        result["current_status"].astype("string").str.upper().fillna("")
        if "current_status" in result.columns
        else pd.Series("", index=result.index, dtype="string")
    )
    probability = (
        pd.to_numeric(result["churn_probability"], errors="coerce")
        if "churn_probability" in result.columns
        else pd.Series(np.nan, index=result.index, dtype=float)
    )
    zones = pd.Series("NOT_SCORED", index=result.index, dtype="string")
    zones.loc[status.eq("SUSPENDED")] = "SUSPENDED"
    zones.loc[status.eq("CHURNED")] = "CHURNED"

    scored = status.eq("ACTIVE") & probability.notna()
    positions = np.flatnonzero(scored.to_numpy())
    if len(positions):
        ranks = probability.iloc[positions].rank(
            method="first",
            ascending=False,
        ).to_numpy()
        red_limit = math.ceil(len(positions) * 0.10)
        amber_limit = math.ceil(len(positions) * 0.30)
        zones.iloc[positions] = np.where(
            ranks <= red_limit,
            "RED",
            np.where(ranks <= amber_limit, "AMBER", "GREEN"),
        )
    result["zone"] = zones
    return result


@st.cache_data(ttl=CACHE_SECONDS, show_spinner=False)
def load_ranked_customers() -> pd.DataFrame:
    """customer_overview + rank-based zone, ek baar nikal kar cache mein."""
    return rank_zone(load_parquet("customer_overview"))


def filter_customers(
    customers: pd.DataFrame,
    *,
    city: str | None = None,
    zone: str | None = None,
) -> pd.DataFrame:
    result = rank_zone(customers)
    for column, value in (("city", city), ("zone", zone)):
        if value and value != "All":
            if column not in result.columns:
                return result.iloc[0:0].reset_index(drop=True)
            result = result.loc[result[column].eq(value)]
    return result.reset_index(drop=True)


def filter_city(
    frame: pd.DataFrame,
    city: str | None = None,
) -> pd.DataFrame:
    result = frame.copy()
    if city and city != "All":
        if "city" not in result.columns:
            return result.iloc[0:0].reset_index(drop=True)
        result = result.loc[result["city"].eq(city)]
    return result.reset_index(drop=True)


def city_summary_with_ranked_zones(
    summary: pd.DataFrame,
    customers: pd.DataFrame,
) -> pd.DataFrame:
    if summary.empty or "city" not in summary.columns:
        return pd.DataFrame()
    ranked = rank_zone(customers)
    if not {"city", "zone"}.issubset(ranked.columns):
        return summary.copy()
    zone_counts = (
        ranked.loc[ranked["zone"].isin(["RED", "AMBER", "GREEN"])]
        .groupby(["city", "zone"], dropna=False)
        .size()
        .unstack(fill_value=0)
        .rename(columns=str.lower)
        .reset_index()
    )
    result = summary.drop(
        columns=["red", "amber", "green"],
        errors="ignore",
    ).merge(zone_counts, on="city", how="left")
    for column in ("red", "amber", "green"):
        if column not in result.columns:
            result[column] = 0
        result[column] = result[column].fillna(0).astype(int)
    return result


def team_summary(
    teams: pd.DataFrame,
    towers: pd.DataFrame,
    alerts: pd.DataFrame,
) -> pd.DataFrame:
    team_ids: set[str] = set()
    for frame in (teams, towers, alerts):
        if "team_id" in frame.columns:
            team_ids.update(frame["team_id"].dropna().astype(str))

    rows = []
    timestamp_columns = (
        "updated_at",
        "resolved_at",
        "acknowledged_at",
        "as_of_date",
        "event_date",
    )
    for team_id in sorted(team_ids):
        team_alerts = (
            alerts.loc[alerts["team_id"].astype("string").eq(team_id)]
            if "team_id" in alerts.columns
            else alerts.iloc[0:0]
        )
        statuses = (
            team_alerts["status"].astype("string").str.upper()
            if "status" in team_alerts.columns
            else pd.Series(index=team_alerts.index, dtype="string")
        )
        assigned_towers = (
            towers.loc[towers["team_id"].astype("string").eq(team_id), "tower_id"]
            .nunique()
            if {"team_id", "tower_id"}.issubset(towers.columns)
            else 0
        )
        times = [
            pd.to_datetime(team_alerts[column], errors="coerce", utc=True)
            for column in timestamp_columns
            if column in team_alerts.columns
        ]
        latest_update = (
            pd.concat(times, axis=1).max(axis=1).max()
            if times and not team_alerts.empty
            else pd.NaT
        )
        acknowledged_by = (
            ", ".join(
                sorted(
                    team_alerts["acknowledged_by"]
                    .dropna()
                    .astype(str)
                    .unique()
                )
            )
            if "acknowledged_by" in team_alerts.columns
            else ""
        )
        rows.append(
            {
                "team_id": team_id,
                "open": int(statuses.eq("OPEN").sum()),
                "acknowledged": int(statuses.eq("ACKNOWLEDGED").sum()),
                "resolved": int(statuses.eq("RESOLVED").sum()),
                "assigned_towers": int(assigned_towers),
                "last_update": latest_update,
                "acknowledged_by": acknowledged_by or "N/A",
            }
        )
    return pd.DataFrame(
        rows,
        columns=[
            "team_id",
            "open",
            "acknowledged",
            "resolved",
            "assigned_towers",
            "last_update",
            "acknowledged_by",
        ],
    )


def offers_uplift_table(
    analysis: dict[str, Any],
    summary: pd.DataFrame,
) -> pd.DataFrame:
    offer_types = analysis.get("by_offer_type", [])
    result = pd.DataFrame(offer_types)
    if result.empty or "offer_type" not in result.columns:
        return pd.DataFrame(
            columns=[
                "offer_type",
                "acceptance_rate",
                "n_treatment",
                "n_control",
                "uplift_recharge_amount_7d",
                "ci_recharge_amount_7d_low",
                "ci_recharge_amount_7d_high",
                "uplift_spend_14d",
                "ci_spend_14d_low",
                "ci_spend_14d_high",
                "uplift_churned_30d",
                "ci_churned_30d_low",
                "ci_churned_30d_high",
            ]
        )

    if {"offer_type", "n_treatment", "n_control"}.issubset(summary.columns):
        sizes = summary.loc[
            summary["n_treatment"].notna() | summary["n_control"].notna(),
            ["offer_type", "n_treatment", "n_control"],
        ].drop_duplicates("offer_type", keep="last")
        if not sizes.empty:
            result = result.drop(
                columns=["n_treatment", "n_control"],
                errors="ignore",
            ).merge(sizes, on="offer_type", how="left")

    for column in ("n_treatment", "n_control"):
        if column not in result.columns:
            result[column] = np.nan
    return result.reset_index(drop=True)


def filter_towers(
    towers: pd.DataFrame,
    *,
    city: str | None = None,
    zone: str | None = None,
    status: str | None = None,
) -> pd.DataFrame:
    result = towers.copy()
    for column, value in (("city", city), ("zone", zone), ("status", status)):
        if value and value != "All" and column in result.columns:
            result = result.loc[result[column].eq(value)]
    return result.reset_index(drop=True)


def filter_alerts(
    alerts: pd.DataFrame,
    *,
    status: str | None = None,
    severity: str | None = None,
    role: str | None = None,
    team_id: str | None = None,
) -> pd.DataFrame:
    result = alerts.copy()
    if role == "field":
        if not team_id or "team_id" not in result.columns:
            return result.iloc[0:0].reset_index(drop=True)
        result = result.loc[result["team_id"].eq(team_id)]
    if status and status != "All" and "status" in result.columns:
        result = result.loc[result["status"].eq(status)]
    if severity and severity != "All" and "severity" in result.columns:
        result = result.loc[result["severity"].eq(severity)]
    return result.reset_index(drop=True)


def aggregate_tower_status_counts(towers: pd.DataFrame) -> pd.DataFrame:
    if "status" not in towers.columns:
        return pd.DataFrame(
            {"status": list(TOWER_STATUSES), "count": [0] * len(TOWER_STATUSES)}
        )
    counts = towers["status"].value_counts()
    return pd.DataFrame(
        {
            "status": list(TOWER_STATUSES),
            "count": [int(counts.get(status, 0)) for status in TOWER_STATUSES],
        }
    )


def sort_impacted_customers(customers: pd.DataFrame) -> pd.DataFrame:
    if "churn_probability" not in customers.columns:
        return customers.reset_index(drop=True).copy()
    return customers.sort_values(
        "churn_probability",
        ascending=False,
        na_position="last",
        kind="stable",
    ).reset_index(drop=True)


def latest_tower_rows(data: pd.DataFrame, tower_id: str) -> pd.DataFrame:
    if "tower_id" not in data.columns:
        return data.iloc[0:0].copy()
    result = data.loc[data["tower_id"].eq(tower_id)].copy()
    if "as_of_date" in result.columns and not result.empty:
        result = result.sort_values("as_of_date", kind="stable").tail(1)
    return result.reset_index(drop=True)


def as_display_badges(
    frame: pd.DataFrame,
    columns: tuple[str, ...],
) -> pd.DataFrame:
    result = frame.copy()
    for column in columns:
        if column in result.columns:
            result[column] = result[column].map(
                lambda value: [] if pd.isna(value) else [str(value)]
            )
    return result