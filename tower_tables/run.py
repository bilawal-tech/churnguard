from __future__ import annotations

import argparse
from datetime import date
from pathlib import Path
from typing import Iterable

import pandas as pd

from live.atomic import write_parquet_atomic
from live.io import read_silver_parquet
from shared.geo import assign_teams

SILVER_DIR = Path("data/silver")
UI_DIR = Path("data/ui")

PERFORMANCE_WINDOW_DAYS = 30
ALERT_LOOKBACK_HOURS = 24
UPTIME_WEIGHT = 50.0
DEGRADED_WEIGHT = 20.0
DROPPED_CALL_WEIGHT = 20.0
ALERT_WEIGHT = 10.0
DROPPED_CALLS_NORMALIZER = 1000.0
ALERT_NORMALIZER_DAYS = 30.0

HEALTH_RANK = {
    "HEALTHY": 0,
    "DEGRADED": 1,
    "CRITICAL": 2,
    "DOWN": 3,
}


def _require_columns(frame: pd.DataFrame, columns: Iterable[str], name: str) -> None:
    missing = set(columns).difference(frame.columns)
    if missing:
        raise ValueError(f"{name} is missing required columns: {sorted(missing)}")


def _normalize_date(value) -> pd.Timestamp:
    return pd.to_datetime(value).normalize()


def _naive_pkt(value) -> pd.Timestamp:
    if pd.isna(value):
        return pd.NaT
    timestamp = pd.to_datetime(value)
    if getattr(timestamp, "tzinfo", None) is not None:
        timestamp = timestamp.tz_convert("Asia/Karachi").tz_localize(None)
    return pd.Timestamp(timestamp)


def _outage_overlap_hours(
    outages: pd.DataFrame,
    tower_id: object,
    start: pd.Timestamp,
    end: pd.Timestamp,
) -> float:
    if outages.empty:
        return 0.0
    rows = outages.loc[outages["tower_id"] == tower_id]
    total = 0.0
    for row in rows.itertuples(index=False):
        outage_start = _naive_pkt(row.start_time)
        outage_end = (
            _naive_pkt(row.end_time)
            if pd.notna(row.end_time)
            else end
        )
        overlap_start = max(outage_start, start)
        overlap_end = min(outage_end, end)
        if overlap_end > overlap_start:
            total += (overlap_end - overlap_start).total_seconds() / 3600.0
    return float(total)


def _asof_window(as_of_date: pd.Timestamp, hours: float) -> tuple[pd.Timestamp, pd.Timestamp]:
    end = as_of_date.normalize() + pd.Timedelta(days=1)
    start = end - pd.Timedelta(hours=hours)
    return start, end


def build_tower_status(
    towers: pd.DataFrame,
    metrics: pd.DataFrame,
    outages: pd.DataFrame,
    tower_risk: pd.DataFrame,
    alert_history: pd.DataFrame,
    as_of_date: pd.Timestamp,
    teams: pd.DataFrame,
) -> pd.DataFrame:
    _require_columns(
        towers,
        ["tower_id", "city", "zone", "lat", "lon"],
        "dim_tower",
    )
    _require_columns(
        metrics,
        ["tower_id", "event_date", "health", "signal_dbm", "load", "active_users"],
        "fact_tower_metrics",
    )
    assigned_towers, missing_team_count = assign_teams(
        towers[["tower_id", "city", "lat", "lon"]],
        teams[["team_id", "city", "base_lat", "base_lon"]],
    )
    teams_by_tower = (
        assigned_towers.drop_duplicates("tower_id")
        .set_index("tower_id")["team_id"]
    )
    if missing_team_count:
        print(
            "Warning: "
            f"{missing_team_count} tower(s) have no same-city field team"
        )

    metrics = metrics.copy()
    metrics["event_date"] = pd.to_datetime(metrics["event_date"]).dt.normalize()
    metrics = metrics.loc[metrics["event_date"] <= as_of_date].copy()
    if "event_time" in metrics.columns:
        sort_columns = ["tower_id", "event_time"]
        metrics = metrics.sort_values(sort_columns)
    else:
        sort_columns = ["tower_id", "event_date"]
    latest_metrics = (
        metrics.sort_values(sort_columns)
        .groupby("tower_id", as_index=False)
        .tail(1)
        .set_index("tower_id")
    )

    risk = tower_risk.copy()
    risk_columns = {"tower_id", "severity"}
    if not risk_columns.issubset(risk.columns):
        risk = pd.DataFrame(columns=list(risk_columns))

    active_risk = (
        risk.sort_values("tower_id")
        .drop_duplicates("tower_id", keep="first")
        .set_index("tower_id")
        if not risk.empty
        else pd.DataFrame()
    )

    history = alert_history.copy()
    last_alert = pd.Series(dtype="object")
    if not history.empty and {"tower_id", "event_date"}.issubset(history.columns):
        history["event_date"] = pd.to_datetime(history["event_date"]).dt.normalize()
        history = history.loc[history["event_date"] <= as_of_date]
        last_alert = history.groupby("tower_id")["event_date"].max()

    _, asof_end = _asof_window(as_of_date, 24)
    rows = []
    for tower in towers.drop_duplicates("tower_id").itertuples(index=False):
        tower_id = tower.tower_id
        latest = latest_metrics.loc[tower_id] if tower_id in latest_metrics.index else None
        health = latest["health"] if latest is not None else None
        outage_active = False
        if not outages.empty:
            outage_rows = outages.loc[
                (outages["tower_id"] == tower_id)
                & (
                    pd.to_datetime(outages["start_time"]).apply(_naive_pkt)
                    <= asof_end
                )
            ]
            outage_active = any(
                pd.isna(row.end_time)
                or _naive_pkt(row.end_time) > as_of_date.normalize()
                for row in outage_rows.itertuples(index=False)
            )

        if outage_active or (pd.notna(health) and str(health).upper() == "DOWN"):
            status = "DOWN"
        elif tower_id in active_risk.index:
            severity = str(active_risk.loc[tower_id, "severity"]).upper()
            status = f"ALERT_{severity}" if severity in ("HIGH", "MEDIUM", "LOW") else "WORKING"
        else:
            status = "WORKING"

        team_id = teams_by_tower.get(tower_id)
        row = {
            "tower_id": tower_id,
            "as_of_date": as_of_date,
            "status": status,
            "health": health,
            "signal_dbm": latest["signal_dbm"] if latest is not None else None,
            "load": latest["load"] if latest is not None else None,
            "active_users": latest["active_users"] if latest is not None else None,
            "team_id": team_id,
            "city": tower.city,
            "zone": tower.zone,
            "last_alert_date": last_alert.get(tower_id),
        }
        rows.append(row)
    return pd.DataFrame(rows)


def build_tower_performance(
    towers: pd.DataFrame,
    metrics: pd.DataFrame,
    outages: pd.DataFrame,
    usage: pd.DataFrame,
    alert_history: pd.DataFrame,
    as_of_date: pd.Timestamp,
) -> pd.DataFrame:
    _require_columns(towers, ["tower_id"], "dim_tower")
    _require_columns(
        metrics,
        ["tower_id", "event_date", "health", "load", "dropped_calls"],
        "fact_tower_metrics",
    )
    _require_columns(outages, ["tower_id", "start_time", "end_time"], "outages")

    metrics = metrics.copy()
    metrics["event_date"] = pd.to_datetime(metrics["event_date"]).dt.normalize()
    start = as_of_date - pd.Timedelta(days=PERFORMANCE_WINDOW_DAYS - 1)
    metrics = metrics.loc[
        (metrics["event_date"] >= start) & (metrics["event_date"] <= as_of_date)
    ]
    outages = outages.copy()
    outages["start_time"] = pd.to_datetime(outages["start_time"])
    outages["end_time"] = pd.to_datetime(outages["end_time"])
    window_start = start.normalize()
    window_end = as_of_date.normalize() + pd.Timedelta(days=1)

    usage_dropped = pd.DataFrame(columns=["tower_id", "dropped_calls"])
    if not usage.empty and "tower_id" in usage.columns:
        usage_dropped = (
            usage.groupby("tower_id", as_index=False)["dropped_calls"].sum()
            if "dropped_calls" in usage.columns
            else pd.DataFrame({"tower_id": [], "dropped_calls": []})
        )

    history = alert_history.copy()
    if not history.empty:
        history["event_date"] = pd.to_datetime(history["event_date"]).dt.normalize()
        history = history.loc[
            (history["event_date"] >= start) & (history["event_date"] <= as_of_date)
        ]
        history = history.loc[history["severity"].isin(["MEDIUM", "HIGH"])]
        alert_counts = history.groupby("tower_id").size()
    else:
        alert_counts = pd.Series(dtype="int64")

    rows = []
    for tower_id in towers["tower_id"].drop_duplicates():
        tower_metrics = metrics.loc[metrics["tower_id"] == tower_id]
        tower_outages = outages.loc[outages["tower_id"] == tower_id]
        outage_hours = _outage_overlap_hours(
            tower_outages,
            tower_id,
            window_start,
            window_end,
        )
        outage_count = sum(
            1
            for row in tower_outages.itertuples(index=False)
            if _naive_pkt(row.start_time) < window_end
            and (
                pd.isna(row.end_time)
                or _naive_pkt(row.end_time) > window_start
            )
        )
        uptime_pct = max(
            0.0,
            100.0 * (1.0 - outage_hours / (PERFORMANCE_WINDOW_DAYS * 24.0)),
        )
        degraded_share = (
            float(tower_metrics["health"].isin(["DEGRADED", "CRITICAL"]).mean())
            if not tower_metrics.empty
            else 0.0
        )
        avg_load = (
            float(tower_metrics["load"].mean())
            if not tower_metrics.empty
            else 0.0
        )
        peak_load = (
            float(tower_metrics["load"].max())
            if not tower_metrics.empty
            else 0.0
        )
        dropped_calls = float(
            usage_dropped.loc[
                usage_dropped["tower_id"] == tower_id,
                "dropped_calls",
            ].sum()
        )
        alert_count = int(alert_counts.get(tower_id, 0))
        degraded_component = 100.0 * (1.0 - degraded_share)
        dropped_component = 100.0 * max(
            0.0,
            1.0 - dropped_calls / DROPPED_CALLS_NORMALIZER,
        )
        alert_component = 100.0 * max(
            0.0,
            1.0 - alert_count / ALERT_NORMALIZER_DAYS,
        )
        score = (
            uptime_pct * UPTIME_WEIGHT / 100.0
            + degraded_component * DEGRADED_WEIGHT / 100.0
            + dropped_component * DROPPED_CALL_WEIGHT / 100.0
            + alert_component * ALERT_WEIGHT / 100.0
        )
        rows.append(
            {
                "tower_id": tower_id,
                "as_of_date": as_of_date,
                "uptime_pct": uptime_pct,
                "outage_count": outage_count,
                "outage_hours": outage_hours,
                "degraded_share": degraded_share,
                "avg_load": avg_load,
                "peak_load": peak_load,
                "dropped_calls": dropped_calls,
                "alert_count": alert_count,
                "performance_score": float(score),
            }
        )

    result = pd.DataFrame(rows)
    if result.empty:
        result["rank"] = pd.Series(dtype="int64")
        result["tier"] = pd.Series(dtype="object")
        return result
    result = result.sort_values(
        ["performance_score", "tower_id"],
        ascending=[False, True],
        kind="stable",
    ).reset_index(drop=True)
    result["rank"] = range(1, len(result) + 1)
    best_cut = (len(result) * 20 + 99) // 100
    bottom_start = (len(result) * 80) // 100 + 1
    result["tier"] = "Okay"
    result.loc[result["rank"] <= best_cut, "tier"] = "Best"
    result.loc[result["rank"] >= bottom_start, "tier"] = "Needs attention"
    return result


def _metric_band(event_time: pd.Series) -> pd.Series:
    parsed = pd.to_datetime(event_time, utc=True)
    if getattr(parsed.dt, "tz", None) is not None:
        parsed = parsed.dt.tz_convert("Asia/Karachi")
    hour = parsed.dt.hour
    return pd.cut(
        hour,
        [-1, 5, 11, 17, 23],
        labels=["Night", "Morning", "Afternoon", "Evening"],
    ).astype("object")


def build_tower_profile(
    towers: pd.DataFrame,
    customers: pd.DataFrame,
    usage: pd.DataFrame,
    metrics: pd.DataFrame,
    as_of_date: pd.Timestamp,
) -> pd.DataFrame:
    _require_columns(towers, ["tower_id", "capacity_users"], "dim_tower")
    _require_columns(customers, ["customer_id", "home_tower_id"], "dim_customer")
    _require_columns(usage, ["customer_id", "tower_id", "event_date"], "fact_usage")

    usage = usage.copy()
    usage["event_date"] = pd.to_datetime(usage["event_date"]).dt.normalize()
    start = as_of_date - pd.Timedelta(days=PERFORMANCE_WINDOW_DAYS - 1)
    usage = usage.loc[
        (usage["event_date"] >= start) & (usage["event_date"] <= as_of_date)
    ]

    metrics = metrics.copy()
    metrics["event_date"] = pd.to_datetime(metrics["event_date"]).dt.normalize()
    metrics = metrics.loc[
        (metrics["event_date"] >= start) & (metrics["event_date"] <= as_of_date)
    ]
    if "band" not in metrics.columns and "event_time" in metrics.columns:
        metrics["band"] = _metric_band(metrics["event_time"])

    segment_column = "segment"
    if segment_column not in customers.columns:
        segment_column = "plan_type"
    if segment_column not in customers.columns:
        segment_column = None

    customer_index = customers.drop_duplicates("customer_id").set_index("customer_id")
    rows = []
    for tower in towers.drop_duplicates("tower_id").itertuples(index=False):
        tower_id = tower.tower_id
        tower_usage = usage.loc[usage["tower_id"] == tower_id]
        served = tower_usage["customer_id"].dropna().drop_duplicates().tolist()
        home_customers = customers.loc[
            customers["home_tower_id"] == tower_id,
            "customer_id",
        ]
        if segment_column:
            segments = customers.loc[
                customers["home_tower_id"] == tower_id,
                segment_column,
            ].fillna("")
            prepaid_share = (
                float(segments.astype(str).str.lower().eq("prepaid").mean())
                if not segments.empty
                else 0.0
            )
        else:
            prepaid_share = 0.0

        roaming = 0
        for customer_id in served:
            if customer_id in customer_index.index:
                if customer_index.loc[customer_id, "home_tower_id"] != tower_id:
                    roaming += 1

        tower_metrics = metrics.loc[metrics["tower_id"] == tower_id]
        band_values = {}
        for band in ("Night", "Morning", "Afternoon", "Evening"):
            if "band" in tower_metrics.columns and "active_users" in tower_metrics.columns:
                values = tower_metrics.loc[
                    tower_metrics["band"].astype(str) == band,
                    "active_users",
                ]
            else:
                values = pd.Series(dtype="float64")
            band_values[f"avg_active_users_{band.lower()}"] = (
                float(values.mean()) if not values.empty else 0.0
            )

        capacity = float(tower.capacity_users) if pd.notna(tower.capacity_users) else 0.0
        peak_active = (
            float(tower_metrics["active_users"].max())
            if not tower_metrics.empty
            else 0.0
        )
        rows.append(
            {
                "tower_id": tower_id,
                "as_of_date": as_of_date,
                "capacity_users": tower.capacity_users,
                "home_customers": int(len(home_customers)),
                "served_customers_30d": int(len(served)),
                "roaming_in_30d": int(roaming),
                "prepaid_share": prepaid_share,
                **band_values,
                "utilization": float(peak_active / capacity) if capacity > 0 else 0.0,
            }
        )
    return pd.DataFrame(rows)


def build_tower_profile_daily(
    towers: pd.DataFrame,
    metrics: pd.DataFrame,
    usage: pd.DataFrame,
    outages: pd.DataFrame,
    as_of_date: pd.Timestamp,
) -> pd.DataFrame:
    _require_columns(metrics, ["tower_id", "event_date", "active_users", "signal_dbm", "health"], "fact_tower_metrics")
    start = as_of_date - pd.Timedelta(days=PERFORMANCE_WINDOW_DAYS - 1)
    metrics = metrics.copy()
    metrics["event_date"] = pd.to_datetime(metrics["event_date"]).dt.normalize()
    metrics = metrics.loc[
        (metrics["event_date"] >= start) & (metrics["event_date"] <= as_of_date)
    ]

    dropped = pd.DataFrame(columns=["tower_id", "event_date", "dropped_calls"])
    if not usage.empty and {"tower_id", "event_date", "dropped_calls"}.issubset(usage.columns):
        dropped = usage.copy()
        dropped["event_date"] = pd.to_datetime(dropped["event_date"]).dt.normalize()
        dropped = dropped.loc[
            (dropped["event_date"] >= start) & (dropped["event_date"] <= as_of_date)
        ]
        dropped = dropped.groupby(
            ["tower_id", "event_date"],
            as_index=False,
        )["dropped_calls"].sum()

    outages = outages.copy()
    outages["start_time"] = pd.to_datetime(outages["start_time"])
    outages["end_time"] = pd.to_datetime(outages["end_time"])

    rows = []
    for tower_id in towers["tower_id"].drop_duplicates():
        tower_metrics = metrics.loc[metrics["tower_id"] == tower_id]
        for event_date, day_metrics in tower_metrics.groupby("event_date"):
            worst_health = max(
                day_metrics["health"].dropna().astype(str).tolist(),
                key=lambda health: HEALTH_RANK.get(health.upper(), 0),
                default="HEALTHY",
            )
            daily_dropped = float(
                dropped.loc[
                    (dropped["tower_id"] == tower_id)
                    & (dropped["event_date"] == event_date),
                    "dropped_calls",
                ].sum()
            )
            day_start = pd.Timestamp(event_date).normalize()
            day_end = day_start + pd.Timedelta(days=1)
            outage_hours = _outage_overlap_hours(
                outages,
                tower_id,
                day_start,
                day_end,
            )
            rows.append(
                {
                    "tower_id": tower_id,
                    "as_of_date": as_of_date,
                    "event_date": day_start,
                    "active_users": float(day_metrics["active_users"].mean()),
                    "avg_signal": float(day_metrics["signal_dbm"].mean()),
                    "worst_health": worst_health,
                    "dropped_calls": daily_dropped,
                    "outage_hours": outage_hours,
                }
            )
    return pd.DataFrame(rows)


def build_tower_alert_report(
    tower_risk: pd.DataFrame,
    metrics: pd.DataFrame,
    usage: pd.DataFrame,
    outages: pd.DataFrame,
    teams: pd.DataFrame,
    as_of_date: pd.Timestamp,
) -> pd.DataFrame:
    if tower_risk.empty:
        return pd.DataFrame(
            columns=[
                "tower_id", "as_of_date", "signal_min", "signal_avg", "load_max",
                "dropped_calls", "outage_hours", "affected_customers_24h",
                "team_id", "team_city", "reason",
            ]
        )
    start, end = _asof_window(as_of_date, ALERT_LOOKBACK_HOURS)
    metrics = metrics.copy()
    metrics["event_time"] = pd.to_datetime(metrics["event_time"], utc=True)
    metrics["event_time"] = metrics["event_time"].dt.tz_convert("Asia/Karachi").dt.tz_localize(None)
    metrics = metrics.loc[
        (metrics["event_time"] >= start) & (metrics["event_time"] < end)
    ]
    usage = usage.copy()
    usage["event_date"] = pd.to_datetime(usage["event_date"]).dt.normalize()
    usage_start = start.normalize()
    usage = usage.loc[
        (usage["event_date"] >= usage_start) & (usage["event_date"] <= as_of_date)
    ]

    team_city = {}
    if not teams.empty and {"team_id", "city"}.issubset(teams.columns):
        team_city = teams.drop_duplicates("team_id").set_index("team_id")["city"].to_dict()

    rows = []
    for alert in tower_risk.itertuples(index=False):
        tower_id = alert.tower_id
        window_metrics = metrics.loc[metrics["tower_id"] == tower_id]
        window_usage = usage.loc[usage["tower_id"] == tower_id]
        rows.append(
            {
                "tower_id": tower_id,
                "as_of_date": as_of_date,
                "signal_min": (
                    float(window_metrics["signal_dbm"].min())
                    if not window_metrics.empty
                    else None
                ),
                "signal_avg": (
                    float(window_metrics["signal_dbm"].mean())
                    if not window_metrics.empty
                    else None
                ),
                "load_max": (
                    float(window_metrics["load"].max())
                    if not window_metrics.empty
                    else None
                ),
                "dropped_calls": (
                    float(window_usage["dropped_calls"].sum())
                    if "dropped_calls" in window_usage.columns
                    else 0.0
                ),
                "outage_hours": _outage_overlap_hours(
                    outages,
                    tower_id,
                    start,
                    end,
                ),
                "affected_customers_24h": int(
                    window_usage["customer_id"].dropna().nunique()
                ),
                "team_id": getattr(alert, "team_id", None),
                "team_city": team_city.get(getattr(alert, "team_id", None)),
                "reason": getattr(alert, "reason", None),
            }
        )
    return pd.DataFrame(rows)


def build_tower_alert_impact(
    tower_risk: pd.DataFrame,
    usage: pd.DataFrame,
    customers: pd.DataFrame,
    churn_scores: pd.DataFrame,
    as_of_date: pd.Timestamp,
) -> pd.DataFrame:
    if tower_risk.empty:
        return pd.DataFrame(
            columns=[
                "tower_id", "as_of_date", "customer_id", "segment",
                "churn_probability", "risk_band", "dropped_calls_24h",
            ]
        )

    start, _ = _asof_window(as_of_date, ALERT_LOOKBACK_HOURS)
    usage = usage.copy()
    usage["event_date"] = pd.to_datetime(usage["event_date"]).dt.normalize()
    usage = usage.loc[
        (usage["event_date"] >= start.normalize()) & (usage["event_date"] <= as_of_date)
    ]
    alert_towers = tower_risk["tower_id"].drop_duplicates().tolist()
    usage = usage.loc[usage["tower_id"].isin(alert_towers)]

    if usage.empty:
        return pd.DataFrame(
            columns=[
                "tower_id", "as_of_date", "customer_id", "segment",
                "churn_probability", "risk_band", "dropped_calls_24h",
            ]
        )

    dropped = (
        usage.groupby(["tower_id", "customer_id"], as_index=False)["dropped_calls"].sum()
        if "dropped_calls" in usage.columns
        else usage[["tower_id", "customer_id"]].drop_duplicates().assign(dropped_calls_24h=0)
    )
    if "dropped_calls" in dropped.columns:
        dropped = dropped.rename(columns={"dropped_calls": "dropped_calls_24h"})

    segment_column = "segment"
    if segment_column not in customers.columns:
        segment_column = "plan_type"
    customer_columns = ["customer_id"]
    if segment_column in customers.columns:
        customer_columns.append(segment_column)
    customers = customers[customer_columns].drop_duplicates("customer_id")
    dropped = dropped.merge(customers, on="customer_id", how="left")
    if segment_column in dropped.columns:
        dropped = dropped.rename(columns={segment_column: "segment"})
    else:
        dropped["segment"] = None

    probability_column = (
        "churn_probability"
        if "churn_probability" in churn_scores.columns
        else "churn_prob"
    )
    score_columns = ["customer_id"]
    if probability_column in churn_scores.columns:
        score_columns.append(probability_column)
    if "risk_band" in churn_scores.columns:
        score_columns.append("risk_band")
    scores = churn_scores[score_columns].drop_duplicates("customer_id")
    dropped = dropped.merge(scores, on="customer_id", how="left")
    if "churn_probability" not in dropped.columns and "churn_prob" in dropped.columns:
        dropped = dropped.rename(columns={"churn_prob": "churn_probability"})
    if "churn_probability" not in dropped.columns:
        dropped["churn_probability"] = None
    if "risk_band" not in dropped.columns:
        dropped["risk_band"] = None
    dropped["as_of_date"] = as_of_date
    return dropped[
        [
            "tower_id",
            "as_of_date",
            "customer_id",
            "segment",
            "churn_probability",
            "risk_band",
            "dropped_calls_24h",
        ]
    ].sort_values(
        ["tower_id", "churn_probability", "customer_id"],
        ascending=[True, False, True],
        na_position="last",
        kind="stable",
    )


def _read_usage_window(
    start: pd.Timestamp,
    end: pd.Timestamp,
    silver_dir: Path = SILVER_DIR,
) -> pd.DataFrame:
    return read_silver_parquet(
        silver_dir,
        "fact_usage",
        columns=["customer_id", "tower_id", "event_date", "band", "dropped_calls"],
        start_date=start.date(),
        end_date=end.date(),
    )


def main(argv=None) -> None:
    parser = argparse.ArgumentParser(description="Build tower UI tables")
    parser.add_argument("--as-of-date")
    args = parser.parse_args(argv)
    requested_date = date.fromisoformat(args.as_of_date) if args.as_of_date else None
    metrics = read_silver_parquet(
        SILVER_DIR,
        "fact_tower_metrics",
        columns=[
            "tower_id",
            "event_date",
            "event_time",
            "health",
            "signal_dbm",
            "load",
            "active_users",
            "dropped_calls",
        ],
    )
    outages = read_silver_parquet(
        SILVER_DIR,
        "outages",
        columns=["outage_id", "tower_id", "start_time", "end_time"],
    )
    towers = pd.read_parquet(
        SILVER_DIR / "dim_tower",
        columns=["tower_id", "city", "zone", "capacity_users", "lat", "lon"],
    )
    customers = pd.read_parquet(
        SILVER_DIR / "dim_customer",
        columns=[
            "customer_id",
            "home_tower_id",
            "segment",
        ],
    )
    teams = pd.read_parquet(
        SILVER_DIR / "dim_field_team",
        columns=["team_id", "city", "base_lat", "base_lon"],
    )
    alert_history = pd.read_parquet(UI_DIR / "tower_alerts_history.parquet")
    tower_risk = pd.read_parquet(UI_DIR / "tower_risk.parquet")
    churn_scores = pd.read_parquet(UI_DIR / "churn_scores.parquet")

    metrics["event_date"] = pd.to_datetime(metrics["event_date"]).dt.normalize()
    if requested_date is not None:
        metrics = metrics.loc[metrics["event_date"] <= pd.Timestamp(requested_date)]
    as_of_date = pd.Timestamp(requested_date) if requested_date else metrics["event_date"].max()
    usage_start = as_of_date - pd.Timedelta(days=PERFORMANCE_WINDOW_DAYS - 1)
    usage = _read_usage_window(usage_start, as_of_date, SILVER_DIR)

    tower_status = build_tower_status(
        towers, metrics, outages, tower_risk, alert_history, as_of_date, teams
    )
    tower_performance = build_tower_performance(
        towers, metrics, outages, usage, alert_history, as_of_date
    )
    tower_profile = build_tower_profile(
        towers, customers, usage, metrics, as_of_date
    )
    tower_profile_daily = build_tower_profile_daily(
        towers, metrics, usage, outages, as_of_date
    )
    tower_alert_report = build_tower_alert_report(
        tower_risk, metrics, usage, outages, teams, as_of_date
    )
    tower_alert_impact = build_tower_alert_impact(
        tower_risk, usage, customers, churn_scores, as_of_date
    )

    UI_DIR.mkdir(parents=True, exist_ok=True)
    write_parquet_atomic(tower_status, UI_DIR / "tower_status.parquet", index=False)
    write_parquet_atomic(tower_performance, UI_DIR / "tower_performance.parquet", index=False)
    write_parquet_atomic(tower_profile, UI_DIR / "tower_profile.parquet", index=False)
    write_parquet_atomic(
        tower_profile_daily,
        UI_DIR / "tower_profile_daily.parquet",
        index=False,
    )
    write_parquet_atomic(
        tower_alert_report,
        UI_DIR / "tower_alert_report.parquet",
        index=False,
    )
    write_parquet_atomic(
        tower_alert_impact,
        UI_DIR / "tower_alert_impact.parquet",
        index=False,
    )

    print(f"Tower status: {len(tower_status)}")
    print(f"Tower performance: {len(tower_performance)}")
    print(f"Tower profiles: {len(tower_profile)}")
    print(f"Tower profile daily rows: {len(tower_profile_daily)}")
    print(f"Tower alert report: {len(tower_alert_report)}")
    print(f"Tower alert impact: {len(tower_alert_impact)}")


if __name__ == "__main__":
    main()
