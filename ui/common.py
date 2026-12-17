"""Compatibility facade for alert storage helpers and legacy geo imports.

New code should import geographic helpers from shared.geo.
"""
from __future__ import annotations

import sqlite3
from pathlib import Path

import pandas as pd

from shared.geo import haversine_km, nearest_team, to_pkt
from ui.settings import UI_DATA_DIR

DB_PATH = UI_DATA_DIR / "alerts.db"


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
