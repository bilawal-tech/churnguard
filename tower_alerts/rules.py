from __future__ import annotations

from typing import Any

import pandas as pd

from shared.geo import assign_teams, to_pkt

HIGH_SIGNAL_THRESHOLD_DBM = -105.0
MEDIUM_DEGRADED_HOURS = 6.0
MEDIUM_SIGNAL_DROP_DB = 6.0
MEDIUM_HIGH_LOAD_THRESHOLD = 1.0
MEDIUM_HIGH_LOAD_HOURS = 3.0
LOW_DEGRADED_EPISODES = 2
MEDIUM_WINDOW_HOURS = 24
SIGNAL_DROP_WINDOW_DAYS = 3
LOW_WINDOW_DAYS = 7
OUTAGE_PRECISION_WINDOW_HOURS = 48
EVALUATION_PERIOD_DAYS = 1
SECONDS_PER_HOUR = 3600.0
ALERT_RECALL_PRIOR_HOURS = 24
ALERT_EPISODE_GAP_DAYS = 1
WARNING_REPEAT_REASONS = ("active_outage", "health_down")
HIGH_WARNING_REASON = "signal_below_critical_threshold"

DEGRADED_HEALTH = ("DEGRADED", "CRITICAL")
SEVERITY_RANK = {"HIGH": 3, "MEDIUM": 2, "LOW": 1}
HISTORY_COLUMNS = ["tower_id", "event_date", "severity", "reason", "team_id"]
RISK_COLUMNS = [
    "tower_id",
    "event_date",
    "city",
    "zone",
    "severity",
    "reason",
    "team_id",
    "status",
    "health",
    "signal_dbm",
    "load",
    "active_users",
]


def _require_columns(frame: pd.DataFrame, columns: set[str], name: str) -> None:
    missing = columns.difference(frame.columns)
    if missing:
        raise ValueError(f"{name} is missing required columns: {sorted(missing)}")


def _prepare_metrics(metrics: pd.DataFrame) -> pd.DataFrame:
    required = {
        "tower_id",
        "event_date",
        "event_time",
        "health",
        "signal_dbm",
        "load",
        "active_users",
    }
    _require_columns(metrics, required, "fact_tower_metrics")
    prepared = metrics.copy()
    prepared["event_time"] = to_pkt(prepared["event_time"])
    prepared["event_date"] = pd.to_datetime(prepared["event_date"]).dt.normalize()
    prepared = prepared.dropna(subset=["tower_id", "event_date", "event_time"])
    return (
        prepared.sort_values(["tower_id", "event_time"], kind="stable")
        .drop_duplicates(["tower_id", "event_time"], keep="last")
        .reset_index(drop=True)
    )


def _prepare_outages(outages: pd.DataFrame) -> pd.DataFrame:
    _require_columns(outages, {"outage_id", "tower_id", "start_time", "end_time"}, "outages")
    prepared = outages.copy()
    prepared["start_time"] = to_pkt(prepared["start_time"])
    prepared["end_time"] = to_pkt(prepared["end_time"])
    prepared["cause"] = (
        prepared["cause"].fillna("unknown").astype(str)
        if "cause" in prepared.columns
        else "unknown"
    )
    return prepared


def _state_hours(
    metrics: pd.DataFrame,
    column: str,
    start_time: pd.Timestamp,
    end_time: pd.Timestamp,
    predicate,
) -> float:
    times = pd.DatetimeIndex(metrics["event_time"])
    start_index = max(int(times.searchsorted(start_time, side="right")) - 1, 0)
    end_index = int(times.searchsorted(end_time, side="left"))
    observations = metrics.iloc[start_index:end_index][["event_time", column]]
    if observations.empty:
        return 0.0

    times = observations["event_time"].tolist()
    values = observations[column].tolist()
    total_seconds = 0.0
    for index, (observed_at, value) in enumerate(zip(times, values)):
        next_at = times[index + 1] if index + 1 < len(times) else end_time
        interval_start = max(observed_at, start_time)
        interval_end = min(next_at, end_time)
        if interval_end > interval_start and predicate(value):
            total_seconds += (interval_end - interval_start).total_seconds()
    return total_seconds / SECONDS_PER_HOUR


def _degraded_episode_count(
    metrics: pd.DataFrame,
    start_time: pd.Timestamp,
    end_time: pd.Timestamp,
) -> int:
    times = pd.DatetimeIndex(metrics["event_time"])
    start_index = max(int(times.searchsorted(start_time, side="left")) - 1, 0)
    end_index = int(times.searchsorted(end_time, side="left"))
    window = metrics.iloc[start_index:end_index]
    bad = window["health"].isin(DEGRADED_HEALTH)
    episode_starts = window.loc[bad & ~bad.shift(1, fill_value=False), "event_time"]
    return int(((episode_starts >= start_time) & (episode_starts < end_time)).sum())


def _daily_signal(
    daily_signals: dict[pd.Timestamp, Any],
    event_date: pd.Timestamp,
) -> float | None:
    signal_dbm = daily_signals.get(event_date)
    if signal_dbm is None or pd.isna(signal_dbm):
        return None
    return float(signal_dbm)


def _nearest_team_id(
    city: Any,
    lat: Any,
    lon: Any,
    teams: list[dict],
) -> tuple[Any, int]:
    tower_frame = pd.DataFrame(
        [
            {
                "tower_id": "__single_tower__",
                "city": city,
                "lat": lat,
                "lon": lon,
            }
        ]
    )
    assigned, missing_team_count = assign_teams(
        tower_frame,
        pd.DataFrame(teams, columns=["team_id", "city", "base_lat", "base_lon"]),
    )
    return assigned.iloc[0]["team_id"], missing_team_count


def evaluate_alerts(
    metrics: pd.DataFrame,
    outages: pd.DataFrame,
    towers: pd.DataFrame,
    teams: pd.DataFrame,
) -> tuple[pd.DataFrame, pd.DataFrame]:
    """Return alert history and the alerts on the latest published metric date."""
    _require_columns(towers, {"tower_id", "city", "zone", "lat", "lon"}, "dim_tower")
    _require_columns(
        teams,
        {"team_id", "city", "base_lat", "base_lon"},
        "dim_field_team",
    )
    readings = _prepare_metrics(metrics)
    outage_rows = _prepare_outages(outages)
    tower_rows = towers.drop_duplicates("tower_id").set_index("tower_id")
    team_rows = [
        row
        for row in teams.to_dict("records")
        if pd.notna(row["city"])
        and pd.notna(row["base_lat"])
        and pd.notna(row["base_lon"])
    ]
    outage_groups = {
        tower_id: group
        for tower_id, group in outage_rows.groupby("tower_id", dropna=True)
    }
    records: list[dict[str, Any]] = []
    missing_team_towers: set[object] = set()
    team_assignments: dict[object, Any] = {}

    for tower_id, tower_metrics in readings.groupby("tower_id", sort=False):
        tower_metrics = tower_metrics.sort_values("event_time", kind="stable").reset_index(drop=True)
        if tower_id not in tower_rows.index:
            continue
        tower = tower_rows.loc[tower_id]
        outage_group = outage_groups.get(tower_id, outage_rows.iloc[0:0])
        daily_groups = {
            pd.Timestamp(day).normalize(): group
            for day, group in tower_metrics.groupby("event_date", sort=True)
        }
        daily_signals = {
            day: group.iloc[-1]["signal_dbm"]
            for day, group in daily_groups.items()
        }

        for event_date in daily_groups:
            day_end = event_date + pd.Timedelta(days=EVALUATION_PERIOD_DAYS)
            day_metrics = daily_groups[event_date]
            if day_metrics.empty:
                continue
            latest = day_metrics.iloc[-1]
            medium_start = day_end - pd.Timedelta(hours=MEDIUM_WINDOW_HOURS)
            signal_reference_day = event_date - pd.Timedelta(days=SIGNAL_DROP_WINDOW_DAYS)
            reference_signal = _daily_signal(daily_signals, signal_reference_day)
            current_signal = latest["signal_dbm"]
            signal_drop = (
                reference_signal is not None
                and pd.notna(current_signal)
                and reference_signal - float(current_signal) >= MEDIUM_SIGNAL_DROP_DB
            )

            active_outage = (
                (outage_group["start_time"] < day_end)
                & (
                    outage_group["end_time"].isna()
                    | (outage_group["end_time"] > event_date)
                )
            ).any()
            critical_signal = (
                day_metrics["signal_dbm"] < HIGH_SIGNAL_THRESHOLD_DBM
            ).fillna(False).any()
            tower_down = (day_metrics["health"] == "DOWN").fillna(False).any()

            degraded_hours = _state_hours(
                tower_metrics,
                "health",
                medium_start,
                day_end,
                lambda value: isinstance(value, str) and value in DEGRADED_HEALTH,
            )
            high_load_hours = _state_hours(
                tower_metrics,
                "load",
                medium_start,
                day_end,
                lambda value: pd.notna(value)
                and value > MEDIUM_HIGH_LOAD_THRESHOLD,
            )
            degraded_dips = _degraded_episode_count(
                tower_metrics,
                day_end - pd.Timedelta(days=LOW_WINDOW_DAYS),
                day_end,
            )

            high_reasons = []
            if active_outage:
                high_reasons.append("active_outage")
            if critical_signal:
                high_reasons.append("signal_below_critical_threshold")
            if tower_down:
                high_reasons.append("health_down")

            medium_reasons = []
            if degraded_hours >= MEDIUM_DEGRADED_HOURS:
                medium_reasons.append("degraded_6h_in_24h")
            if signal_drop:
                medium_reasons.append("signal_drop_6db_in_3d")
            if high_load_hours >= MEDIUM_HIGH_LOAD_HOURS:
                medium_reasons.append("load_above_1_for_3h")

            low_reasons = (
                ["two_degraded_episodes_in_7d"]
                if degraded_dips >= LOW_DEGRADED_EPISODES
                else []
            )
            if high_reasons:
                severity, reasons = "HIGH", high_reasons
            elif medium_reasons:
                severity, reasons = "MEDIUM", medium_reasons
            elif low_reasons:
                severity, reasons = "LOW", low_reasons
            else:
                continue

            if tower_id not in team_assignments:
                team_id, missing_team_count = _nearest_team_id(
                    tower["city"],
                    tower["lat"],
                    tower["lon"],
                    team_rows,
                )
                team_assignments[tower_id] = team_id
                if missing_team_count:
                    missing_team_towers.add(tower_id)
            team_id = team_assignments[tower_id]
            records.append(
                {
                    "tower_id": tower_id,
                    "event_date": event_date.date(),
                    "severity": severity,
                    "reason": ";".join(reasons),
                    "team_id": team_id,
                    "city": tower["city"],
                    "zone": tower["zone"],
                    "status": "OPEN",
                    "health": latest["health"],
                    "signal_dbm": latest["signal_dbm"],
                    "load": latest["load"],
                    "active_users": latest["active_users"],
                }
            )

    if missing_team_towers:
        print(
            "Warning: "
            f"{len(missing_team_towers)} tower(s) have no same-city field team"
        )
    history = pd.DataFrame.from_records(records)
    if history.empty:
        history = pd.DataFrame(columns=RISK_COLUMNS)
    else:
        history["_severity_rank"] = history["severity"].map(SEVERITY_RANK)
        history = history.sort_values(
            ["event_date", "_severity_rank", "active_users", "tower_id"],
            ascending=[True, False, False, True],
            na_position="last",
            kind="stable",
        ).drop(columns="_severity_rank")
    history = history.reset_index(drop=True)
    current_date = (
        readings["event_date"].max().date() if not readings.empty else None
    )
    current = history.loc[history["event_date"] == current_date].copy()
    if not current.empty:
        current["_severity_rank"] = current["severity"].map(SEVERITY_RANK)
        current = current.sort_values(
            ["_severity_rank", "active_users", "tower_id"],
            ascending=[False, False, True],
            na_position="last",
            kind="stable",
        ).drop(columns="_severity_rank")
    return history[HISTORY_COLUMNS].copy(), current[RISK_COLUMNS].reset_index(drop=True)


def evaluate_backtest(
    history: pd.DataFrame,
    outages: pd.DataFrame,
) -> dict[str, Any]:
    """Summarize prior-24-hour alert recall and 48-hour outage precision."""
    outage_rows = _prepare_outages(outages)
    valid_outages = outage_rows.dropna(subset=["start_time", "tower_id"]).copy()
    alert_rows = history.copy()
    if not alert_rows.empty and "reason" not in alert_rows.columns:
        alert_rows["reason"] = ""
    if not alert_rows.empty:
        alert_rows["alert_time"] = (
            pd.to_datetime(alert_rows["event_date"]).dt.normalize()
            + pd.Timedelta(days=EVALUATION_PERIOD_DAYS)
        )
        alert_rows["reason"] = (
            alert_rows["reason"]
            .fillna("")
            .apply(lambda value: str(value).strip())
        )
    else:
        alert_rows["alert_time"] = pd.Series(dtype="datetime64[ns]")

    def reason_set(value: Any) -> set[str]:
        if pd.isna(value) or not str(value).strip():
            return set()
        return {item.strip() for item in str(value).split(";") if item.strip()}

    def is_repeat_alert(row: Any) -> bool:
        reasons = reason_set(row.reason)
        return bool(reasons.intersection(WARNING_REPEAT_REASONS))

    def is_warning_alert(row: Any) -> bool:
        return row.severity in ("MEDIUM", "HIGH") and not is_repeat_alert(row)

    outage_checks = []
    warning_recall_hits = 0
    repeat_outage_alerts_excluded = 0
    medium_recall_hits = 0
    high_recall_hits = 0
    lead_hours: list[float] = []
    warning_caught_outage_ids: set[Any] = set()
    for outage in valid_outages.itertuples(index=False):
        matching = alert_rows.loc[
            (alert_rows["tower_id"] == outage.tower_id)
            & alert_rows["severity"].isin(["MEDIUM", "HIGH"])
            & (
                alert_rows["alert_time"]
                >= outage.start_time
                - pd.Timedelta(hours=ALERT_RECALL_PRIOR_HOURS)
            )
            & (alert_rows["alert_time"] < outage.start_time)
        ]
        repeat_matches = matching.apply(
            lambda row: is_repeat_alert(row),
            axis=1,
        )
        repeat_outage_alerts_excluded += int(repeat_matches.sum())
        warning_matches = matching.loc[
            ~matching.apply(lambda row: is_repeat_alert(row), axis=1)
        ]
        warning_hit = not warning_matches.empty
        warning_recall_hits += int(warning_hit)
        if warning_hit:
            warning_caught_outage_ids.add(outage.outage_id)

        medium_matches = warning_matches.loc[
            warning_matches["severity"] == "MEDIUM"
        ]
        medium_recall_hits += int(not medium_matches.empty)

        high_matches = warning_matches.loc[
            (warning_matches["severity"] == "HIGH")
            & warning_matches["reason"].apply(
                lambda reason: HIGH_WARNING_REASON in reason_set(reason)
            )
        ]
        high_recall_hits += int(not high_matches.empty)

        if warning_hit:
            lead_hours.append(
                (outage.start_time - warning_matches["alert_time"].min())
                / pd.Timedelta(hours=1)
            )

        outage_checks.append(
            {
                "outage_id": outage.outage_id,
                "tower_id": outage.tower_id,
                "start_time": str(outage.start_time),
                "alert_in_prior_24h": not matching.empty,
                "cause": outage.cause,
                "matching_alert_dates": [
                    str(value)
                    for value in matching["event_date"].tolist()
                ],
            }
        )

    future_outage_alerts = 0
    for alert in alert_rows.itertuples(index=False):
        same_tower = valid_outages.loc[
            (valid_outages["tower_id"] == alert.tower_id)
            & (valid_outages["start_time"] >= alert.alert_time)
            & (
                valid_outages["start_time"]
                <= alert.alert_time
                + pd.Timedelta(hours=OUTAGE_PRECISION_WINDOW_HOURS)
            )
        ]
        future_outage_alerts += int(not same_tower.empty)

    total_outages = len(outage_checks)
    total_alerts = len(alert_rows)
    matched_outages = sum(item["alert_in_prior_24h"] for item in outage_checks)
    total_outages = len(outage_checks)
    severity_counts = {
        severity: int((history["severity"] == severity).sum())
        if not history.empty
        else 0
        for severity in ("HIGH", "MEDIUM", "LOW")
    }

    recall_by_cause: dict[str, dict[str, Any]] = {}
    missed_outages = []
    if valid_outages.empty:
        recall_by_cause = {}
    else:
        caught_by_id = warning_caught_outage_ids
        for cause, cause_rows in valid_outages.groupby("cause", dropna=False):
            cause_name = "unknown" if pd.isna(cause) else str(cause)
            cause_outages = list(cause_rows.itertuples(index=False))
            caught = sum(row.outage_id in caught_by_id for row in cause_outages)
            missed = [
                str(row.outage_id)
                for row in cause_outages
                if row.outage_id not in caught_by_id
            ]
            missed_outages.extend(missed)
            recall_by_cause[cause_name] = {
                "outages": len(cause_outages),
                "caught": int(caught),
                "recall": float(caught / len(cause_outages)) if cause_outages else 0.0,
            }

    alert_dates = (
        pd.to_datetime(alert_rows["event_date"]).dt.normalize()
        if not alert_rows.empty
        else pd.Series(dtype="datetime64[ns]")
    )
    episode_alerts = alert_rows.loc[
        alert_rows["severity"].isin(["MEDIUM", "HIGH"])
    ].copy()
    episode_alerts["episode_date"] = pd.to_datetime(
        episode_alerts["event_date"]
    ).dt.normalize()
    episodes: list[list[pd.Timestamp]] = []
    if not episode_alerts.empty:
        for _, tower_alerts in episode_alerts.groupby("tower_id", sort=True):
            tower_dates = sorted(set(tower_alerts["episode_date"].tolist()))
            if not tower_dates:
                continue
            current_episode = [tower_dates[0]]
            for event_date in tower_dates[1:]:
                if (
                    event_date - current_episode[-1]
                    <= pd.Timedelta(days=ALERT_EPISODE_GAP_DAYS)
                ):
                    current_episode.append(event_date)
                else:
                    episodes.append(current_episode)
                    current_episode = [event_date]
            episodes.append(current_episode)

    episode_precision_hits = 0
    episode_tower_dates: dict[int, tuple[Any, pd.Timestamp, pd.Timestamp]] = {}
    episode_index = 0
    for _, tower_alerts in episode_alerts.groupby("tower_id", sort=True):
        tower_dates = sorted(set(tower_alerts["episode_date"].tolist()))
        tower_id = tower_alerts["tower_id"].iloc[0]
        current = []
        for event_date in tower_dates:
            if not current or (
                event_date - current[-1]
                <= pd.Timedelta(days=ALERT_EPISODE_GAP_DAYS)
            ):
                current.append(event_date)
            else:
                episode_tower_dates[episode_index] = (
                    tower_id,
                    current[0],
                    current[-1],
                )
                episode_index += 1
                current = [event_date]
        if current:
            episode_tower_dates[episode_index] = (
                tower_id,
                current[0],
                current[-1],
            )
            episode_index += 1

    for tower_id, first_date, last_date in episode_tower_dates.values():
        episode_start = pd.Timestamp(first_date).normalize()
        episode_start = episode_start + pd.Timedelta(days=EVALUATION_PERIOD_DAYS)
        episode_end = pd.Timestamp(last_date).normalize()
        episode_end = (
            episode_end
            + pd.Timedelta(days=EVALUATION_PERIOD_DAYS)
            + pd.Timedelta(hours=OUTAGE_PRECISION_WINDOW_HOURS)
        )
        episode_has_outage = valid_outages.loc[
            (valid_outages["tower_id"] == tower_id)
            & (valid_outages["start_time"] >= episode_start)
            & (valid_outages["start_time"] <= episode_end)
        ]
        episode_precision_hits += int(not episode_has_outage.empty)

    episode_count = len(episode_tower_dates)
    episode_precision = (
        float(episode_precision_hits / episode_count)
        if episode_count
        else 0.0
    )

    base_windows = []
    tower_ids = set(alert_rows["tower_id"].dropna().tolist())
    tower_ids.update(valid_outages["tower_id"].dropna().tolist())
    window_dates = []
    date_sources = []
    if not alert_rows.empty:
        date_sources.extend(alert_rows["event_date"].tolist())
    if not valid_outages.empty:
        date_sources.extend(
            valid_outages["start_time"].dt.normalize().tolist()
        )
    if date_sources:
        date_sources = [pd.Timestamp(value).normalize() for value in date_sources]
        min_date = min(date_sources)
        max_date = max(date_sources)
        for tower_id in tower_ids:
            for window_date in pd.date_range(min_date, max_date, freq="D"):
                base_windows.append((tower_id, pd.Timestamp(window_date).normalize()))
    base_windows_hit = sum(
        not valid_outages.loc[
            (valid_outages["tower_id"] == tower_id)
            & (
                valid_outages["start_time"]
                >= window_date + pd.Timedelta(days=EVALUATION_PERIOD_DAYS)
            )
            & (
                valid_outages["start_time"]
                <= window_date
                + pd.Timedelta(days=EVALUATION_PERIOD_DAYS)
                + pd.Timedelta(hours=OUTAGE_PRECISION_WINDOW_HOURS)
            )
        ].empty
        for tower_id, window_date in base_windows
    )
    base_rate = (
        float(base_windows_hit / len(base_windows))
        if base_windows
        else 0.0
    )
    precision_lift = (
        float(episode_precision / base_rate)
        if base_rate > 0
        else 0.0
    )

    return {
        "backtest": {
            "outage_count": total_outages,
            "outages_with_medium_or_high_alert_in_prior_24h": int(matched_outages),
            "recall": float(matched_outages / total_outages) if total_outages else 0.0,
            "alert_count": total_alerts,
            "alerts_followed_by_outage_within_48h": int(future_outage_alerts),
            "precision": float(future_outage_alerts / total_alerts) if total_alerts else 0.0,
            "outages": outage_checks,
            "recall_warning_only": float(
                warning_recall_hits / total_outages
            ) if total_outages else 0.0,
            "repeat_outage_alerts_excluded": int(repeat_outage_alerts_excluded),
            "lead_median_hours": float(
                pd.Series(lead_hours).median()
            ) if lead_hours else 0.0,
            "lead_mean_hours": float(
                sum(lead_hours) / len(lead_hours)
            ) if lead_hours else 0.0,
            "lead_share_ge_6h": float(
                sum(hours >= 6.0 for hours in lead_hours) / len(lead_hours)
            ) if lead_hours else 0.0,
            "recall_medium_only": float(
                medium_recall_hits / total_outages
            ) if total_outages else 0.0,
            "recall_high_only": float(
                high_recall_hits / total_outages
            ) if total_outages else 0.0,
            "recall_by_cause": recall_by_cause,
            "missed_outages_count": len(missed_outages),
            "episode_count": episode_count,
            "episode_precision": episode_precision,
            "base_rate_48h": base_rate,
            "precision_lift": precision_lift,
        },
        "severity_counts": severity_counts,
    }
