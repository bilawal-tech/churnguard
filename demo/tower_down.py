from __future__ import annotations

import argparse
import math
from pathlib import Path
from typing import Any

import pandas as pd

from demo.common import (
    affected_customer_estimate,
    append_records,
    as_date_string,
    ensure_backup,
    read_parquet,
    restore_dtypes,
    write_parquet,
    write_state,
)


def _latest_row(frame: pd.DataFrame, tower_id: str, date_column: str) -> pd.Series | None:
    if frame.empty or "tower_id" not in frame.columns:
        return None
    rows = frame.loc[frame["tower_id"].eq(tower_id)]
    if rows.empty:
        return None
    if date_column in rows.columns:
        rows = rows.assign(_sort_date=pd.to_datetime(rows[date_column], errors="coerce"))
        rows = rows.sort_values("_sort_date", kind="stable")
    return rows.iloc[-1]


def _select_tower(status: pd.DataFrame, alerts: pd.DataFrame) -> str:
    if "tower_id" not in status.columns or "status" not in status.columns:
        raise ValueError("tower_status must contain tower_id and status columns")
    candidates = status.loc[status["status"].eq("WORKING"), "tower_id"].dropna().unique()
    alerted = set()
    if {"tower_id", "final_severity"}.issubset(alerts.columns):
        alerted = set(alerts.loc[alerts["final_severity"].notna(), "tower_id"].dropna())
    available = sorted(str(tower) for tower in candidates if tower not in alerted)
    if not available:
        raise ValueError("No WORKING tower without a current alert is available")
    return available[0]


def _valid_team_id(value: Any) -> bool:
    return not pd.isna(value) and bool(str(value).strip())


def _haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = (
        math.sin((p2 - p1) / 2) ** 2
        + math.cos(p1)
        * math.cos(p2)
        * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    )
    return 2 * 6371.0 * math.asin(math.sqrt(a))


def _resolve_team_id(
    data_dir: Path,
    tower_id: str,
    status_team_id: Any,
    requested_team_id: str | None,
) -> str | None:
    silver_dir = data_dir.parent / "silver"
    team_frame = None
    if requested_team_id is not None or not _valid_team_id(status_team_id):
        team_path = silver_dir / "dim_field_team"
        if not team_path.exists():
            return None
        team_frame = pd.read_parquet(team_path)
        if not {"team_id", "city", "base_lat", "base_lon"}.issubset(team_frame.columns):
            raise ValueError("dim_field_team must contain team_id, city, base_lat and base_lon")

    if requested_team_id is not None:
        matching = team_frame.loc[
            team_frame["team_id"].map(
                lambda value: _valid_team_id(value) and str(value).strip() == requested_team_id.strip()
            )
        ]
        return requested_team_id.strip() if not matching.empty else None

    if _valid_team_id(status_team_id):
        return str(status_team_id).strip()

    tower_path = silver_dir / "dim_tower"
    if not tower_path.exists():
        return None
    tower_frame = pd.read_parquet(tower_path)
    if not {"tower_id", "city", "lat", "lon"}.issubset(tower_frame.columns):
        raise ValueError("dim_tower must contain tower_id, city, lat and lon")
    tower_rows = tower_frame.loc[tower_frame["tower_id"].eq(tower_id)]
    if tower_rows.empty:
        return None

    tower = tower_rows.iloc[0]
    if pd.isna(tower["city"]) or pd.isna(tower["lat"]) or pd.isna(tower["lon"]):
        return None
    candidates = team_frame.loc[
        team_frame["city"].eq(tower["city"])
        & team_frame["team_id"].map(_valid_team_id)
        & team_frame["base_lat"].notna()
        & team_frame["base_lon"].notna()
    ].copy()
    if candidates.empty:
        return None
    distances = candidates.apply(
        lambda row: _haversine_km(
            float(tower["lat"]),
            float(tower["lon"]),
            float(row["base_lat"]),
            float(row["base_lon"]),
        ),
        axis=1,
    )
    return str(candidates.loc[distances.idxmin(), "team_id"]).strip()


def _update_tower_row(
    frame: pd.DataFrame,
    tower_id: str,
    values: dict[str, Any],
) -> pd.DataFrame:
    if "tower_id" not in frame.columns:
        raise ValueError("Parquet data must contain a tower_id column")
    matches = frame.index[frame["tower_id"].eq(tower_id)]
    if len(matches):
        frame.loc[matches[-1], [key for key in values if key in frame.columns]] = [
            values[key] for key in values if key in frame.columns
        ]
    else:
        frame = append_records(frame, [{"tower_id": tower_id, **values}])
    return frame


def _report_values(
    data_dir: Path,
    tower_id: str,
    status_row: pd.Series,
    mode: str,
    team_id: str,
) -> dict[str, Any]:
    profile = read_parquet(data_dir, "tower_profile.parquet")
    daily = read_parquet(data_dir, "tower_profile_daily.parquet")
    profile_row = _latest_row(profile, tower_id, "as_of_date")
    daily_row = _latest_row(daily, tower_id, "event_date")
    values: dict[str, Any] = {
        "tower_id": tower_id,
        "as_of_date": status_row.get("as_of_date"),
        "signal_min": daily_row.get("avg_signal") if daily_row is not None else None,
        "signal_avg": daily_row.get("avg_signal") if daily_row is not None else None,
        "load_max": status_row.get("load"),
        "dropped_calls": daily_row.get("dropped_calls") if daily_row is not None else 0,
        "outage_hours": daily_row.get("outage_hours") if daily_row is not None else 0,
        "affected_customers_24h": affected_customer_estimate(
            profile_row.get("served_customers_30d") if profile_row is not None else None
        ),
        "team_id": team_id,
        "team_city": status_row.get("city"),
        "reason": "Demo tower down" if mode == "down" else "Demo tower degraded",
    }
    return values


def _impact_rows(data_dir: Path, tower_id: str, status_row: pd.Series) -> list[dict[str, Any]]:
    serving = read_parquet(data_dir, "customer_tower_serving.parquet")
    customers = read_parquet(data_dir, "customer_overview.parquet")
    if not {"tower_id", "customer_id"}.issubset(serving.columns):
        raise ValueError("customer_tower_serving must contain tower_id and customer_id")
    if "customer_id" not in customers.columns:
        raise ValueError("customer_overview must contain customer_id")
    tower_customers = serving.loc[serving["tower_id"].eq(tower_id), ["customer_id"]]
    wanted = [
        column
        for column in ("customer_id", "segment", "churn_probability", "risk_band")
        if column in customers.columns
    ]
    joined = tower_customers.merge(customers[wanted], on="customer_id", how="inner")
    if "churn_probability" in joined.columns:
        joined = joined.sort_values(
            "churn_probability", ascending=False, kind="stable", na_position="last"
        )
    joined = joined.head(300)
    records: list[dict[str, Any]] = []
    for row in joined.to_dict(orient="records"):
        records.append(
            {
                "tower_id": tower_id,
                "as_of_date": status_row.get("as_of_date"),
                **row,
                "dropped_calls_24h": 0.0,
            }
        )
    return records


def tower_down(
    tower: str | None = None,
    mode: str = "down",
    data_dir: Path = Path("data/ui"),
    team_id: str | None = None,
) -> str:
    if mode not in {"down", "degrade"}:
        raise ValueError("mode must be 'down' or 'degrade'")
    data_dir = Path(data_dir)
    status_original = read_parquet(data_dir, "tower_status.parquet")
    alerts_original = read_parquet(data_dir, "tower_alerts_combined.parquet")
    selected_tower = tower or _select_tower(status_original, alerts_original)

    if "tower_id" not in status_original.columns:
        raise ValueError("tower_status must contain tower_id")
    matches = status_original.loc[status_original["tower_id"].eq(selected_tower)]
    if matches.empty:
        raise ValueError(f"Tower not found in tower_status: {selected_tower}")
    status_row = matches.iloc[-1]
    if "as_of_date" not in status_original.columns:
        raise ValueError("tower_status must contain as_of_date")
    selected_team_id = _resolve_team_id(
        data_dir, selected_tower, status_row.get("team_id"), team_id
    )
    if not selected_team_id:
        message = "No field team found for this tower"
        print(message)
        raise ValueError(message)
    status_row = status_row.copy()
    status_row["team_id"] = selected_team_id
    alert_id = f"{selected_tower}:{as_date_string(status_row['as_of_date'])}"

    ensure_backup(data_dir)

    if mode == "down":
        status_values = {"status": "DOWN", "health": "DOWN", "team_id": selected_team_id}
        alert_values = {
            "severity_a": "HIGH",
            "risk_score_b": 0.9,
            "final_severity": "HIGH",
            "source": "demo",
            "team_id": selected_team_id,
        }
    else:
        status_values = {"status": "ALERT_MEDIUM", "team_id": selected_team_id}
        alert_values = {
            "severity_a": "MEDIUM",
            "risk_score_b": 0.4,
            "final_severity": "MEDIUM",
            "source": "demo",
            "team_id": selected_team_id,
        }

    status = _update_tower_row(status_original.copy(), selected_tower, status_values)
    alerts = _update_tower_row(alerts_original.copy(), selected_tower, alert_values)
    report_original = read_parquet(data_dir, "tower_alert_report.parquet")
    report = report_original.loc[~report_original["tower_id"].eq(selected_tower)].copy()
    report = append_records(
        report,
        [_report_values(data_dir, selected_tower, status_row, mode, selected_team_id)],
    )
    impact_original = read_parquet(data_dir, "tower_alert_impact.parquet")
    impact = impact_original.loc[~impact_original["tower_id"].eq(selected_tower)].copy()
    impact = append_records(impact, _impact_rows(data_dir, selected_tower, status_row))

    write_parquet(restore_dtypes(status, status_original), data_dir / "tower_status.parquet")
    write_parquet(restore_dtypes(alerts, alerts_original), data_dir / "tower_alerts_combined.parquet")
    write_parquet(restore_dtypes(report, report_original), data_dir / "tower_alert_report.parquet")
    write_parquet(restore_dtypes(impact, impact_original), data_dir / "tower_alert_impact.parquet")
    write_state(data_dir, selected_tower, alert_id)

    print(f"Alert ID: {alert_id}")
    print(f"Team ID: {selected_team_id}")
    print(f"City: {status_row.get('city')}")
    print("Open the Alerts page (refresh in 30 s) and log in as that team")
    return alert_id


def main() -> None:
    parser = argparse.ArgumentParser(description="Create a reversible tower-down demo alert.")
    parser.add_argument("--tower", help="Tower ID; defaults to a WORKING tower without an alert")
    parser.add_argument("--mode", choices=("down", "degrade"), default="down")
    parser.add_argument("--data-dir", type=Path, default=Path("data/ui"))
    parser.add_argument("--team", metavar="TEAM_ID", help="Field team ID to assign to the alert")
    args = parser.parse_args()
    tower_down(tower=args.tower, mode=args.mode, data_dir=args.data_dir, team_id=args.team)


if __name__ == "__main__":
    main()
