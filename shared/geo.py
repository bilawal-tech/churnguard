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


def assign_teams(
    towers_df: pd.DataFrame,
    teams_df: pd.DataFrame,
) -> tuple[pd.DataFrame, int]:
    required_towers = {"tower_id", "city", "lat", "lon"}
    required_teams = {"team_id", "city", "base_lat", "base_lon"}
    missing_towers = required_towers.difference(towers_df.columns)
    if missing_towers:
        raise ValueError(
            f"towers_df is missing required columns: {sorted(missing_towers)}"
        )
    missing_teams = required_teams.difference(teams_df.columns)
    if missing_teams:
        raise ValueError(
            f"teams_df is missing required columns: {sorted(missing_teams)}"
        )

    valid_teams = teams_df.copy()
    valid_teams["base_lat"] = pd.to_numeric(valid_teams["base_lat"], errors="coerce")
    valid_teams["base_lon"] = pd.to_numeric(valid_teams["base_lon"], errors="coerce")
    valid_teams = valid_teams.loc[
        valid_teams["team_id"].notna()
        & valid_teams["city"].notna()
        & valid_teams["base_lat"].notna()
        & valid_teams["base_lon"].notna()
    ].copy()
    valid_teams = valid_teams.loc[
        valid_teams["base_lat"].map(math.isfinite)
        & valid_teams["base_lon"].map(math.isfinite)
    ]
    valid_teams["_team_id_sort"] = valid_teams["team_id"].astype(str)
    valid_teams = valid_teams.sort_values("_team_id_sort", kind="stable")
    teams_by_city = {
        city: group.drop(columns="_team_id_sort").to_dict("records")
        for city, group in valid_teams.groupby("city", sort=False)
    }

    assigned = towers_df.copy()
    assigned_team_ids = []
    missing_team_count = 0
    for tower in assigned.itertuples(index=False):
        if pd.isna(tower.city) or pd.isna(tower.lat) or pd.isna(tower.lon):
            assigned_team_ids.append(None)
            missing_team_count += 1
            continue
        lat = pd.to_numeric(tower.lat, errors="coerce")
        lon = pd.to_numeric(tower.lon, errors="coerce")
        if (
            pd.isna(lat)
            or pd.isna(lon)
            or not math.isfinite(lat)
            or not math.isfinite(lon)
        ):
            assigned_team_ids.append(None)
            missing_team_count += 1
            continue
        team_id, _ = nearest_team(
            tower.city,
            float(lat),
            float(lon),
            teams_by_city.get(tower.city, []),
        )
        assigned_team_ids.append(team_id)
        if team_id is None:
            missing_team_count += 1

    assigned["team_id"] = pd.Series(
        assigned_team_ids,
        index=assigned.index,
        dtype=object,
    )
    return assigned, missing_team_count
