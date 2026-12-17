from __future__ import annotations

import math

import pandas as pd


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
