from __future__ import annotations

import time

import pandas as pd
import plotly.express as px
import streamlit as st

from ui import api_client
from ui.data import load_parquet, team_summary
from ui.views._components import (
    choice_control,
    format_count,
    render_kpis,
    render_table,
    style_plotly_figure,
)

NO_DATA = "Data not available yet"
ALERT_CACHE_SECONDS = 30
STATUS_COLORS = {"Open": "#c0392b", "Acknowledged": "#e08e0b", "Resolved": "#2e8b57"}
SEVERITY_ORDER = {"HIGH": 0, "MEDIUM": 1, "LOW": 2}
ALERT_LABELS = {
    "tower_id": "Tower",
    "city": "City",
    "zone": "Zone",
    "severity": "Severity",
    "reason": "Reason",
    "source": "Found by",
    "status": "Status",
    "affected_customers_24h": "Customers affected",
    "acknowledged_by": "Acknowledged by",
    "acknowledged_at": "Acknowledged at",
    "resolved_at": "Resolved at",
}


def _show_chart(figure, key: str, alt: str) -> None:
    style_plotly_figure(figure)
    try:
        st.plotly_chart(figure, key=key, width="stretch", alt=alt)
    except TypeError:  # purane Streamlit mein alt ya width nahi hota
        st.plotly_chart(figure, key=key)


def _alerts() -> pd.DataFrame | None:
    """Alerts API se, 30 second cache (har click par HTTP call nahi)."""
    team = st.session_state.get("team_id")
    cached = st.session_state.get("_teams_alerts")
    if cached and cached[0] == team and time.monotonic() - cached[1] < ALERT_CACHE_SECONDS:
        return cached[2]
    try:
        frame = pd.DataFrame(api_client.get_alerts())
    except api_client.APIError as exc:
        st.error(str(exc))
        return None
    st.session_state["_teams_alerts"] = (team, time.monotonic(), frame)
    return frame


def _latest_towers(towers: pd.DataFrame) -> pd.DataFrame:
    if towers.empty or "tower_id" not in towers.columns:
        return pd.DataFrame()
    result = towers.copy()
    if "as_of_date" in result.columns:
        result = result.sort_values("as_of_date", kind="stable")
    return result.drop_duplicates("tower_id", keep="last").reset_index(drop=True)


# --------------------------------------------------------------- all teams
def _render_all_teams(summary: pd.DataFrame) -> None:
    st.caption("How is each field team handling its alerts?")
    render_kpis(
        {
            "Teams": format_count(len(summary)),
            "Teams with open alerts": format_count(int((summary["open"] > 0).sum())),
            "Open": format_count(int(summary["open"].sum())),
            "Acknowledged": format_count(int(summary["acknowledged"].sum())),
            "Resolved": format_count(int(summary["resolved"].sum())),
        }
    )
    st.caption(
        "Open: nobody has picked the alert up yet. Acknowledged: a team is working on it. "
        "Resolved: fixed."
    )

    ordered = summary.sort_values(["open", "acknowledged"], ascending=False, kind="stable")
    chart_data = ordered.melt(
        id_vars="team_id",
        value_vars=["open", "acknowledged", "resolved"],
        var_name="status",
        value_name="alerts",
    )
    chart_data["status"] = chart_data["status"].str.capitalize()
    figure = px.bar(
        chart_data,
        x="team_id",
        y="alerts",
        color="status",
        barmode="stack",
        category_orders={"team_id": ordered["team_id"].tolist(), "status": list(STATUS_COLORS)},
        color_discrete_map=STATUS_COLORS,
        labels={"team_id": "Team", "alerts": "Alerts", "status": "Status"},
    )
    figure.update_layout(margin={"t": 10, "b": 10})
    _show_chart(figure, "team_alert_status", "Open, acknowledged and resolved alerts by team")

    st.subheader("All teams")
    render_table(
        ordered,
        {
            "team_id": "Team",
            "open": "Open",
            "acknowledged": "Acknowledged",
            "resolved": "Resolved",
            "assigned_towers": "Towers",
            "last_update": "Last update",
            "acknowledged_by": "Acknowledged by",
        },
        count_columns=("open", "acknowledged", "resolved", "assigned_towers"),
        datetime_columns=("last_update",),
        alt="Alert counts, towers and latest update for every team",
    )


# ---------------------------------------------------------------- one team
def _render_one_team(summary: pd.DataFrame, alerts: pd.DataFrame, towers: pd.DataFrame) -> None:
    st.caption("Pick a team to see its alerts and its towers.")
    team_ids = summary["team_id"].astype(str).tolist()
    team = st.selectbox("Search team", team_ids, key="teams_selected_team")
    row = summary.loc[summary["team_id"].astype(str).eq(team)].iloc[0]
    render_kpis(
        {
            "Open": format_count(row["open"]),
            "Acknowledged": format_count(row["acknowledged"]),
            "Resolved": format_count(row["resolved"]),
            "Towers": format_count(row["assigned_towers"]),
        }
    )

    st.subheader("Alerts")
    mine = (
        alerts.loc[alerts["team_id"].astype("string").eq(team)]
        if "team_id" in alerts.columns
        else pd.DataFrame()
    )
    if mine.empty:
        st.info("No alerts for this team.")
    else:
        status = choice_control("Status", ["All", "OPEN", "ACKNOWLEDGED", "RESOLVED"], "teams_status_filter")
        if status != "All" and "status" in mine.columns:
            mine = mine.loc[mine["status"].astype("string").str.upper().eq(status)]
        if "severity" in mine.columns:
            mine = mine.assign(
                _order=mine["severity"].astype("string").str.upper().map(SEVERITY_ORDER)
            ).sort_values("_order", kind="stable", na_position="last")
        labels = {column: name for column, name in ALERT_LABELS.items() if column in mine.columns}
        if mine.empty:
            st.info("No alerts with this status.")
        else:
            render_table(
                mine,
                labels,
                badge_columns=("zone", "severity", "status"),
                count_columns=("affected_customers_24h",),
                datetime_columns=("acknowledged_at", "resolved_at"),
                alt=f"Alerts assigned to team {team}",
            )

    st.subheader("Towers of this team")
    if towers.empty or "team_id" not in towers.columns:
        st.info(NO_DATA)
        return
    team_towers = towers.loc[towers["team_id"].astype("string").eq(team)]
    if team_towers.empty:
        st.info("No towers assigned to this team.")
        return
    labels = {
        column: name
        for column, name in {"tower_id": "Tower", "city": "City", "zone": "Zone", "status": "Status"}.items()
        if column in team_towers.columns
    }
    render_table(
        team_towers,
        labels,
        badge_columns=("status",),
        alt=f"Towers assigned to team {team}",
    )


def render() -> None:
    st.title("Teams", icon=":material/groups_2:")
    st.caption("Field-team alert workload and activity.")
    if st.session_state.get("role") != "management":
        st.warning("This page is only for the management role.")
        return

    alerts = _alerts()
    if alerts is None:
        return
    towers = _latest_towers(load_parquet("tower_status"))
    summary = team_summary(pd.DataFrame(), towers, alerts)
    if summary.empty:
        st.info(NO_DATA)
        return

    all_tab, one_tab = st.tabs(["All teams", "One team"])
    with all_tab:
        _render_all_teams(summary)
    with one_tab:
        _render_one_team(summary, alerts, towers)