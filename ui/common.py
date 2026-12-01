"""Compatibility helpers retained for the existing UI alert utility tests."""
from __future__ import annotations

import math
import sqlite3
from pathlib import Path

import pandas as pd

from ui.settings import UI_DATA_DIR

DB_PATH = UI_DATA_DIR / "alerts.db"


def to_pkt(series: pd.Series) -> pd.Series:
    """Convert UTC timestamps to naive Asia/Karachi local times."""
    parsed = pd.to_datetime(series)
    if parsed.dt.tz is None:
        parsed = parsed.dt.tz_localize("UTC")
    return parsed.dt.tz_convert("Asia/Karachi").dt.tz_localize(None)


def haversine_km(lat1: float, lon1: float, lat2: float, lon2: float) -> float:
    p1, p2 = math.radians(lat1), math.radians(lat2)
    a = (
        math.sin((p2 - p1) / 2) ** 2
        + math.cos(p1)
        * math.cos(p2)
        * math.sin(math.radians(lon2 - lon1) / 2) ** 2
    )
    return 2 * 6371.0 * math.asin(math.sqrt(a))


def nearest_team(city: str, lat: float, lon: float, teams: list[dict]):
    """Return the closest same-city team as (team_id, km), or (None, None)."""
    best = None
    for team in teams:
        if team["city"] != city:
            continue
        distance = haversine_km(lat, lon, team["base_lat"], team["base_lon"])
        if best is None or distance < best[1]:
            best = (team["team_id"], distance)
    return (best[0], round(best[1], 1)) if best else (None, None)


def db(path: str | Path = DB_PATH) -> sqlite3.Connection:
    Path(path).parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(path, check_same_thread=False)
    connection.execute(
        "CREATE TABLE IF NOT EXISTS alerts (alert_id TEXT PRIMARY KEY, tower_id TEXT, "
        "team_id TEXT, status TEXT, created_sim TEXT, ack_sim TEXT, resolved_sim TEXT, note TEXT)"
    )
    return connection


def sync_alerts(connection: sqlite3.Connection, rows) -> None:
    connection.executemany(
        "INSERT OR IGNORE INTO alerts(alert_id, tower_id, team_id, status, created_sim) "
        "VALUES(?, ?, ?, 'OPEN', ?)",
        rows,
    )
    connection.commit()


def set_status(
    connection: sqlite3.Connection,
    alert_id: str,
    status: str,
    sim_time: str,
    note: str = "",
) -> None:
    if status == "ACKNOWLEDGED":
        connection.execute(
            "UPDATE alerts SET status=?, ack_sim=? WHERE alert_id=?",
            (status, sim_time, alert_id),
        )
    elif status == "RESOLVED":
        connection.execute(
            "UPDATE alerts SET status=?, resolved_sim=?, "
            "ack_sim=COALESCE(ack_sim, ?), note=? WHERE alert_id=?",
            (status, sim_time, sim_time, note, alert_id),
        )
    connection.commit()


def read_alerts(connection: sqlite3.Connection) -> pd.DataFrame:
    return pd.read_sql_query(
        "SELECT * FROM alerts ORDER BY created_sim DESC",
        connection,
    )


def reset(connection: sqlite3.Connection) -> None:
    connection.execute("DELETE FROM alerts")
    connection.commit()
