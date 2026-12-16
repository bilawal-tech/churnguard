from __future__ import annotations

import time

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from plotly.subplots import make_subplots

from ui import api_client
from ui.data import load_parquet
from ui.settings import AMBER, BOTTLE, GREY, RED
from ui.views._components import (
    BADGE_ICONS,
    format_percent,
    render_kpis,
    render_table,
    style_plotly_figure,
)

NO_DATA = "Data not available yet"
ALERT_CACHE_SECONDS = 30


def _show_chart(figure, key: str, alt: str) -> None:
    style_plotly_figure(figure)
    try:
        st.plotly_chart(figure, key=key, width="stretch", alt=alt)
    except TypeError:  # purane Streamlit mein alt ya width nahi hota
        st.plotly_chart(figure, key=key)


def _badge(value: object) -> str:
    text = "N/A" if value is None or pd.isna(value) else str(value)
    return f"{BADGE_ICONS.get(text.upper(), chr(0x26AA))} {text}"


def _text(value: object) -> str:
    return "N/A" if value is None or pd.isna(value) else str(value)


def _number(value: object) -> float | None:
    try:
        number = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    return None if pd.isna(number) else number


def _fmt(value: object, pattern: str) -> str:
    number = _number(value)
    return "N/A" if number is None else pattern.format(number)


def _row(table: str, tower_id: str) -> pd.Series | None:
    """Is tower ki sab se nayi row (poori table nahi parhte)."""
    try:
        rows = load_parquet(table, filters=(("tower_id", "==", tower_id),))
    except ValueError:  # table settings mein configured nahi
        return None
    if rows.empty:
        return None
    if "as_of_date" in rows.columns:
        rows = rows.sort_values("as_of_date", kind="stable")
    return rows.iloc[-1]


def _tower_ids() -> list[str]:
    status = load_parquet("tower_status", columns=("tower_id",))
    if status.empty or "tower_id" not in status.columns:
        return []
    return sorted(status["tower_id"].dropna().astype(str).unique())


def _alerts() -> pd.DataFrame | None:
    """Alerts API se, 30 second cache."""
    team = st.session_state.get("team_id")
    cached = st.session_state.get("_detail_alerts")
    if cached and cached[0] == team and time.monotonic() - cached[1] < ALERT_CACHE_SECONDS:
        return cached[2]
    try:
        frame = pd.DataFrame(api_client.get_alerts())
    except api_client.APIError as exc:
        st.error(str(exc))
        return None
    st.session_state["_detail_alerts"] = (team, time.monotonic(), frame)
    return frame


def _sentence(tower_id: str, status: pd.Series | None) -> str:
    if status is None:
        return f"**{tower_id}**: no status is available."
    state = str(status.get("status", "")).upper()
    where = f"{_text(status.get('city'))} / {_text(status.get('zone'))}"
    team = _text(status.get("team_id"))
    meaning = {
        "WORKING": "is working normally",
        "ALERT_LOW": "is working, with a low-level alert",
        "ALERT_MEDIUM": "is working, with a medium-level alert",
        "ALERT_HIGH": "has a high-level alert",
        "DOWN": "is **down** right now",
    }.get(state, f"has status {state}")
    return f"**{tower_id}** ({where}) {meaning}. Looked after by team **{team}**."


# --------------------------------------------------------------- overview
def _render_overview(tower_id: str, status, profile, performance) -> None:
    st.info(_sentence(tower_id, status))
    rank = _number(performance.get("rank")) if performance is not None else None
    tier = _text(performance.get("tier")).replace("Needs attention", "Lowest 20%") if performance is not None else "N/A"
    render_kpis(
        {
            "Status": _text(status.get("status")) if status is not None else "N/A",
            "Team": _text(status.get("team_id")) if status is not None else "N/A",
            "Rank (of 110)": "N/A" if rank is None else f"{int(rank)} ({tier})",
            "Uptime, 30 days": _fmt(performance.get("uptime_pct") if performance is not None else None, "{:.1f}%"),
        }
    )
    if profile is None:
        st.info(NO_DATA)
        return
    render_kpis(
        {
            "Capacity (users)": _fmt(profile.get("capacity_users"), "{:,.0f}"),
            "Home customers": _fmt(profile.get("home_customers"), "{:,.0f}"),
            "Customers served, 30 days": _fmt(profile.get("served_customers_30d"), "{:,.0f}"),
            "From other towers": _fmt(profile.get("roaming_in_30d"), "{:,.0f}"),
            "Peak use of capacity": format_percent(_number(profile.get("utilization"))),
        }
    )
    st.caption(
        "Home customers: people whose home tower is this one. From other towers: customers "
        "from neighbouring towers who used this one. Peak use is the busiest moment compared "
        "with capacity."
    )

    st.subheader("Busiest times of day")
    bands = {
        "Night": "avg_active_users_night",
        "Morning": "avg_active_users_morning",
        "Afternoon": "avg_active_users_afternoon",
        "Evening": "avg_active_users_evening",
    }
    values = [
        {"Time of day": band, "Average users": _number(profile.get(column))}
        for band, column in bands.items()
        if column in profile.index
    ]
    chart = pd.DataFrame(values).dropna() if values else pd.DataFrame()
    if chart.empty:
        st.info(NO_DATA)
        return
    figure = px.bar(chart, x="Time of day", y="Average users", color_discrete_sequence=[BOTTLE])
    figure.update_layout(margin={"t": 10, "b": 10}, height=300)
    _show_chart(figure, f"tower_bands_{tower_id}", "Average users by time of day")


# ---------------------------------------------------------- last 30 days
def _render_trend(tower_id: str) -> None:
    daily = load_parquet("tower_profile_daily", filters=(("tower_id", "==", tower_id),))
    if daily.empty or "event_date" not in daily.columns:
        st.info(NO_DATA)
        return
    daily = daily.copy()
    daily["event_date"] = pd.to_datetime(daily["event_date"], errors="coerce")
    daily = daily.dropna(subset=["event_date"]).sort_values("event_date")

    st.subheader("Users and signal")
    figure = make_subplots(specs=[[{"secondary_y": True}]])
    if "active_users" in daily.columns:
        figure.add_trace(
            go.Scatter(x=daily["event_date"], y=daily["active_users"], name="Active users",
                       line={"color": BOTTLE}),
            secondary_y=False,
        )
    if "avg_signal" in daily.columns:
        figure.add_trace(
            go.Scatter(x=daily["event_date"], y=daily["avg_signal"], name="Signal (dBm)",
                       line={"color": AMBER}),
            secondary_y=True,
        )
    figure.update_layout(legend_title_text="", margin={"t": 10, "b": 10})
    figure.update_yaxes(title_text="Active users", secondary_y=False)
    figure.update_yaxes(title_text="Signal (dBm)", secondary_y=True)
    _show_chart(figure, f"tower_trend_{tower_id}", "Daily active users and average signal")
    st.caption("A falling signal line can be an early sign of trouble. Below about -95 dBm is weak.")

    left, right = st.columns(2)
    for column, field, title, color in (
        (left, "dropped_calls", "Dropped calls per day", RED),
        (right, "outage_hours", "Hours down per day", GREY),
    ):
        with column:
            st.subheader(title)
            if field not in daily.columns:
                st.info(NO_DATA)
                continue
            bar = px.bar(daily, x="event_date", y=field,
                         labels={"event_date": "Date", field: title},
                         color_discrete_sequence=[color])
            bar.update_layout(margin={"t": 10, "b": 10}, height=300)
            _show_chart(bar, f"tower_{field}_{tower_id}", title)


# ----------------------------------------------------------------- alerts
def _render_alerts(tower_id: str) -> None:
    st.subheader("Current alert")
    current = _alerts()
    if current is not None and not current.empty and "tower_id" in current.columns:
        mine = current.loc[current["tower_id"].eq(tower_id)]
        if mine.empty:
            st.success("No current alert for this tower.")
        else:
            labels = {
                "severity": "Severity", "reason": "Reason", "status": "Status",
                "team_id": "Team", "acknowledged_by": "Acknowledged by",
                "acknowledged_at": "Acknowledged at",
            }
            render_table(
                mine,
                {c: n for c, n in labels.items() if c in mine.columns},
                badge_columns=("severity", "status"),
                datetime_columns=("acknowledged_at",),
                alt=f"Current alert for tower {tower_id}",
            )
            st.caption("To acknowledge or resolve it, use the Alerts page.")
    elif current is not None:
        st.success("No current alert for this tower.")

    st.subheader("Past alerts")
    history = load_parquet("tower_alerts_history", filters=(("tower_id", "==", tower_id),))
    if history.empty:
        st.info("No alert history for this tower.")
        return
    if "event_date" in history.columns:
        history = history.assign(event_date=pd.to_datetime(history["event_date"], errors="coerce"))
        history = history.sort_values("event_date", ascending=False, kind="stable")
    labels = {
        "event_date": "Date", "severity": "Severity", "reason": "Reason", "team_id": "Assigned team",
    }
    render_table(
        history,
        {c: n for c, n in labels.items() if c in history.columns},
        badge_columns=("severity",),
        datetime_columns=("event_date",),
        alt=f"Past alerts for tower {tower_id}",
    )
    st.caption("One row per day on which a rule raised an alert.")


def render() -> None:
    st.title("Tower detail", icon=":material/analytics:")
    st.caption("One tower: its condition, customers, last 30 days and alerts.")
    tower_ids = _tower_ids()
    if not tower_ids:
        st.info(NO_DATA)
        return
    selected = st.session_state.get("selected_tower_id")
    index = tower_ids.index(selected) if selected in tower_ids else 0
    tower_id = st.selectbox("Search tower", tower_ids, index=index)
    st.session_state["selected_tower_id"] = tower_id

    status = _row("tower_status", tower_id)
    profile = _row("tower_profile", tower_id)
    performance = _row("tower_performance", tower_id)

    overview_tab, trend_tab, alert_tab = st.tabs(["Overview", "Last 30 days", "Alerts"])
    with overview_tab:
        _render_overview(tower_id, status, profile, performance)
    with trend_tab:
        _render_trend(tower_id)
    with alert_tab:
        _render_alerts(tower_id)