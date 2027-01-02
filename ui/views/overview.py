from __future__ import annotations

import time

import pandas as pd
import plotly.express as px
import streamlit as st

from ui import api_client
from ui.data import aggregate_tower_status_counts, load_parquet, team_summary
from ui.settings import AMBER, BOTTLE, GREEN, LOW_ALERT, NEUTRAL, RED
from ui.views._components import (
    format_count,
    format_percent,
    render_kpis,
    render_table,
    style_plotly_figure,
)

NO_DATA = "Data not available yet"
ALERT_CACHE_SECONDS = 30
SEVERITY_COLORS = {"HIGH": RED, "MEDIUM": AMBER, "LOW": GREEN}
STATUS_COLORS = {
    "WORKING": GREEN,
    "ALERT_LOW": LOW_ALERT,
    "ALERT_MEDIUM": AMBER,
    "ALERT_HIGH": RED,
    "DOWN": NEUTRAL,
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
    cached = st.session_state.get("_overview_alerts")
    if cached and cached[0] == team and time.monotonic() - cached[1] < ALERT_CACHE_SECONDS:
        return cached[2]
    try:
        frame = pd.DataFrame(api_client.get_alerts())
    except api_client.APIError as exc:
        st.error(str(exc))
        return None
    st.session_state["_overview_alerts"] = (team, time.monotonic(), frame)
    return frame


def _latest_towers(towers: pd.DataFrame) -> pd.DataFrame:
    if towers.empty or "tower_id" not in towers.columns:
        return pd.DataFrame()
    result = towers.copy()
    if "as_of_date" in result.columns:
        result = result.sort_values("as_of_date", kind="stable")
    return result.drop_duplicates("tower_id", keep="last").reset_index(drop=True)


def _kpis(customers: pd.DataFrame, towers: pd.DataFrame, alerts: pd.DataFrame | None) -> dict[str, str]:
    if customers.empty or "current_status" not in customers.columns:
        total = active = churn_rate = "N/A"
    else:
        status = customers["current_status"].astype("string").str.upper()
        total = format_count(len(customers))
        active = format_count(int(status.eq("ACTIVE").sum()))
        churn_rate = format_percent(status.eq("CHURNED").sum() / len(customers))

    if {"tower_id", "status"}.issubset(towers.columns):
        working = towers["status"].astype("string").str.upper().eq("WORKING").sum()
        towers_text = f"{int(working):,} of {towers['tower_id'].nunique():,}"
    else:
        towers_text = "N/A"

    if alerts is None or (not alerts.empty and "status" not in alerts.columns):
        open_alerts = "N/A"
    elif alerts.empty:
        open_alerts = "0"
    else:
        open_alerts = format_count(int(alerts["status"].astype("string").str.upper().eq("OPEN").sum()))

    return {
        "Customers": total,
        "Active now": active,
        "Churned so far": churn_rate,
        "Towers working": towers_text,
        "Open alerts": open_alerts,
    }


def _render_city_churn(customers: pd.DataFrame) -> None:
    st.subheader("Churn by city")
    if customers.empty or not {"city", "current_status"}.issubset(customers.columns):
        st.info(NO_DATA)
        return
    frame = customers.assign(
        city=customers["city"].fillna("Unknown"),
        churned=customers["current_status"].astype("string").str.upper().eq("CHURNED"),
    )
    by_city = frame.groupby("city", as_index=False).agg(
        customers=("churned", "size"), churn_rate=("churned", "mean")
    ).sort_values("churn_rate")
    figure = px.bar(
        by_city,
        x="churn_rate",
        y="city",
        orientation="h",
        text=by_city["churn_rate"].map(format_percent),
        labels={"churn_rate": "Churned so far", "city": "City"},
        color_discrete_sequence=[BOTTLE],
    )
    figure.update_layout(xaxis_tickformat=".0%", margin={"t": 10, "b": 10})
    _show_chart(figure, "overview_city_churn", "Share of customers churned in each city")
    st.caption("Full city table and risk zones are on the Customers page.")


def _render_tower_status(towers: pd.DataFrame) -> None:
    st.subheader("Tower status")
    if towers.empty or "status" not in towers.columns:
        st.info(NO_DATA)
        return
    counts = aggregate_tower_status_counts(towers)
    figure = px.bar(
        counts,
        x="status",
        y="count",
        color="status",
        color_discrete_map=STATUS_COLORS,
        labels={"status": "Status", "count": "Towers"},
    )
    figure.update_layout(margin={"t": 10, "b": 10}, showlegend=False)
    _show_chart(figure, "overview_tower_status", "Number of towers by status")


def _render_alerts(alerts: pd.DataFrame | None) -> None:
    st.subheader("Alerts still to handle")
    if alerts is None:
        st.info(NO_DATA)
        return
    order = ["HIGH", "MEDIUM", "LOW"]
    if alerts.empty:
        counts = pd.Series(0, index=order)
    elif not {"severity", "status"}.issubset(alerts.columns):
        st.info(NO_DATA)
        return
    else:
        pending = alerts.loc[~alerts["status"].astype("string").str.upper().eq("RESOLVED")]
        counts = (
            pending["severity"].astype("string").str.upper().value_counts().reindex(order, fill_value=0)
        )
    chart_data = pd.DataFrame({"severity": order, "alerts": counts.reindex(order).to_numpy()})
    figure = px.bar(
        chart_data,
        x="severity",
        y="alerts",
        color="severity",
        color_discrete_map=SEVERITY_COLORS,
        labels={"severity": "Severity", "alerts": "Alerts"},
    )
    figure.update_layout(margin={"t": 10, "b": 10}, showlegend=False)
    _show_chart(figure, "overview_alert_severity", "Unresolved alerts by severity")
    st.caption("Open and acknowledged alerts. Resolved ones are not counted.")


def _render_risky_towers(towers: pd.DataFrame) -> None:
    st.subheader("Towers most likely to fail soon")
    risk = load_parquet("tower_alerts_combined")
    if risk.empty or not {"tower_id", "risk_score_b"}.issubset(risk.columns):
        st.info(NO_DATA)
        return
    risk = risk.copy()
    risk["risk_score_b"] = pd.to_numeric(risk["risk_score_b"], errors="coerce")
    risk = (
        risk.sort_values("risk_score_b", ascending=False, na_position="last", kind="stable")
        .drop_duplicates("tower_id")
        .head(10)
    )
    if not towers.empty and "tower_id" in towers.columns:
        extra = towers[[c for c in ("tower_id", "city", "zone") if c in towers.columns]].drop_duplicates("tower_id")
        risk = risk.drop(columns=[c for c in ("city", "zone") if c in risk.columns]).merge(
            extra, on="tower_id", how="left"
        )
    labels = {
        "tower_id": "Tower",
        "city": "City",
        "zone": "Zone",
        "risk_score_b": "Chance of outage in 24 hours",
        "final_severity": "Alert level",
        "source": "Found by",
        "team_id": "Team",
    }
    labels = {column: name for column, name in labels.items() if column in risk.columns}
    render_table(
        risk,
        labels,
        badge_columns=("final_severity",),
        percent_columns=("risk_score_b",),
        alt="Ten towers with the highest chance of failing in the next 24 hours",
    )
    st.caption(
        "Score from the machine-learning model. It catches hardware and overload "
        "failures, not sudden power or fibre cuts."
    )


def _render_busy_teams(alerts: pd.DataFrame | None, towers: pd.DataFrame) -> None:
    st.subheader("Teams with the most open alerts")
    if alerts is None or alerts.empty or "team_id" not in alerts.columns:
        st.info(NO_DATA if alerts is None else "No alerts yet.")
        return
    summary = team_summary(pd.DataFrame(), towers, alerts)
    if summary.empty:
        st.info(NO_DATA)
        return
    top = summary.sort_values(["open", "acknowledged"], ascending=False, kind="stable").head(5)
    render_table(
        top,
        {
            "team_id": "Team",
            "open": "Open",
            "acknowledged": "Acknowledged",
            "resolved": "Resolved",
            "assigned_towers": "Towers",
        },
        count_columns=("open", "acknowledged", "resolved", "assigned_towers"),
        alt="Five teams with the most open alerts",
    )
    st.caption("Every team is on the Teams page.")


def render() -> None:
    st.title("Overview", icon=":material/dashboard:")
    st.caption("One-screen summary of customers, towers and alerts. Details are on the other pages.")

    customers = load_parquet("customer_overview", columns=("customer_id", "current_status", "city"))
    towers = _latest_towers(load_parquet("tower_status"))
    alerts = _alerts()

    render_kpis(_kpis(customers, towers, alerts))

    left, right = st.columns(2)
    with left:
        _render_tower_status(towers)
    with right:
        _render_alerts(alerts)

    _render_risky_towers(towers)

    bottom_left, bottom_right = st.columns(2)
    with bottom_left:
        _render_city_churn(customers)
    with bottom_right:
        _render_busy_teams(alerts, towers)