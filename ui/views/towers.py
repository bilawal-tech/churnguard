from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from ui.data import aggregate_tower_status_counts, filter_towers, load_parquet
from ui.settings import AMBER, GREEN, LOW_ALERT, RED
from ui.views._components import (
    choice_control,
    format_count,
    render_kpis,
    render_table,
    style_plotly_figure,
)

NO_DATA = "Data not available yet"
STATUS_COLORS = {
    "WORKING": GREEN,
    "ALERT_LOW": LOW_ALERT,
    "ALERT_MEDIUM": AMBER,
    "ALERT_HIGH": RED,
    "DOWN": "#555f69",
}
ALERT_STATUSES = ("ALERT_LOW", "ALERT_MEDIUM", "ALERT_HIGH")
TIER_LABELS = {"Best": "Best 20%", "Okay": "Middle 60%", "Lowest 20%": "Lowest 20%"}


def _show_chart(figure, key: str, alt: str) -> None:
    style_plotly_figure(figure)
    try:
        st.plotly_chart(figure, key=key, width="stretch", alt=alt)
    except TypeError:  # purane Streamlit mein alt ya width nahi hota
        st.plotly_chart(figure, key=key)


def tower_kpi_values(towers: pd.DataFrame) -> dict[str, str]:
    labels = ("Total towers", "Working", "On alert", "Down", "Average uptime")
    if towers.empty:
        return {label: "N/A" for label in labels}

    unique_towers = towers.drop_duplicates("tower_id") if "tower_id" in towers.columns else towers
    total = (
        f"{unique_towers['tower_id'].nunique():,}"
        if "tower_id" in unique_towers.columns
        else "N/A"
    )

    if "status" in unique_towers.columns and "tower_id" in unique_towers.columns:
        statuses = unique_towers["status"].astype("string").str.upper()

        def count_statuses(options: set[str]) -> str:
            return f"{unique_towers.loc[statuses.isin(options), 'tower_id'].nunique():,}"

        working = count_statuses({"WORKING"})
        on_alert = count_statuses(set(ALERT_STATUSES))
        down = count_statuses({"DOWN"})
    else:
        working = on_alert = down = "N/A"

    if "uptime_pct" in unique_towers.columns:
        uptime = pd.to_numeric(unique_towers["uptime_pct"], errors="coerce").dropna()
        average_uptime = f"{uptime.mean():.1f}%" if not uptime.empty else "N/A"
    else:
        average_uptime = "N/A"

    return {
        "Total towers": total,
        "Working": working,
        "On alert": on_alert,
        "Down": down,
        "Average uptime": average_uptime,
    }


def _load_tower_table() -> pd.DataFrame:
    status = load_parquet("tower_status")
    if status.empty:
        return status
    for table_name in ("tower_performance", "tower_profile"):
        try:
            extra = load_parquet(table_name)
        except ValueError:  # table settings mein configured nahi
            continue
        if extra.empty or "tower_id" not in extra.columns:
            continue
        extra = extra.drop(columns=["as_of_date"], errors="ignore")
        common = [c for c in extra.columns if c != "tower_id" and c in status.columns]
        status = status.merge(extra.drop(columns=common), on="tower_id", how="left")
    if "tier" in status.columns:
        status["tier"] = status["tier"].replace({"Needs attention": "Lowest 20%"})
    return status


# ----------------------------------------------------------- status tab
STATUS_COLUMNS = {
    "tower_id": "Tower",
    "status": "Status",
    "city": "City",
    "zone": "Zone",
    "active_users": "Users now",
    "team_id": "Team",
    "uptime_pct": "Uptime (30 days, %)",
}


def _status_table(frame: pd.DataFrame) -> None:
    labels = {c: n for c, n in STATUS_COLUMNS.items() if c in frame.columns}
    render_table(
        frame,
        labels,
        badge_columns=("status",),
        count_columns=("active_users",),
        decimal_columns=("uptime_pct",),
        alt="Tower status",
    )


def _open_detail(tower_ids: list[str]) -> None:
    st.subheader("Open one tower")
    current = st.session_state.get("selected_tower_id")
    index = tower_ids.index(current) if current in tower_ids else 0
    selected = st.selectbox("Search tower", tower_ids, index=index, key="tower_to_open")
    if st.button("Open tower detail", icon=":material/arrow_forward:"):
        st.session_state["selected_tower_id"] = selected
        st.session_state["tower_detail_selection"] = selected
        page = st.session_state.get("tower_detail_page")
        if page is not None:
            st.switch_page(page)


def _render_status(towers: pd.DataFrame) -> None:
    st.caption("Which towers are working, which have an alert, and which are down?")
    cities = sorted(towers["city"].dropna().astype(str).unique()) if "city" in towers.columns else []
    city = choice_control("City", ["All", *cities], "tower_city_filter")
    scoped = filter_towers(towers, city=city)

    zones = sorted(scoped["zone"].dropna().astype(str).unique()) if "zone" in scoped.columns else []
    zone = st.selectbox("Zone", ["All", *zones], key=f"tower_zone_filter_{city}")
    filtered = filter_towers(scoped, zone=zone)
    if filtered.empty:
        st.info("No towers match these filters.")
        return

    counts = aggregate_tower_status_counts(filtered)
    figure = px.bar(
        counts,
        x="status",
        y="count",
        color="status",
        color_discrete_map=STATUS_COLORS,
        labels={"status": "Status", "count": "Towers"},
    )
    figure.update_layout(margin={"t": 10, "b": 10}, showlegend=False, height=280)
    _show_chart(figure, "tower_status_counts", "Number of towers by status")
    st.caption(
        "Alert levels come from the rule-based and machine-learning alerts. "
        "DOWN means the tower is out right now."
    )

    statuses = (
        filtered["status"].astype("string").str.upper()
        if "status" in filtered.columns
        else pd.Series("", index=filtered.index, dtype="string")
    )
    groups = [
        ("All", filtered),
        ("Working", filtered.loc[statuses.eq("WORKING")]),
        ("On alert", filtered.loc[statuses.isin(ALERT_STATUSES)]),
        ("Down", filtered.loc[statuses.eq("DOWN")]),
    ]
    tabs = st.tabs([f"{label} ({group['tower_id'].nunique():,})" for label, group in groups])
    for tab, (label, group) in zip(tabs, groups):
        with tab:
            if group.empty:
                st.info(f"No {label.lower()} towers.")
            else:
                _status_table(group)

    _open_detail(sorted(filtered["tower_id"].dropna().astype(str).unique()))


# ------------------------------------------------------- performance tab
def _render_performance(towers: pd.DataFrame) -> None:
    st.caption("Which towers have performed best over the last 30 days?")
    needed = {"performance_score", "rank", "tier"}
    if not needed.issubset(towers.columns):
        st.info(NO_DATA)
        return
    data = towers.copy()
    data["performance_score"] = pd.to_numeric(data["performance_score"], errors="coerce")
    data["rank"] = pd.to_numeric(data["rank"], errors="coerce")
    tiers = data["tier"].value_counts()
    average = data["performance_score"].mean()
    render_kpis(
        {
            "Best 20%": format_count(tiers.get("Best", 0)),
            "Middle 60%": format_count(tiers.get("Okay", 0)),
            "Lowest 20%": format_count(tiers.get("Lowest 20%", 0)),
            "Average score": "N/A" if pd.isna(average) else f"{average:.1f} / 100",
        }
    )
    with st.expander("How is the score worked out?"):
        st.write(
            "Each tower gets a score out of 100 from four things over 30 days: how long "
            "it stayed up (most important), how often its signal was weak, how many calls "
            "dropped, and how many alerts it raised. Towers are then ranked from 1 (best)."
        )
        st.write(
            "In this simulated network the towers are quite similar, so scores sit close "
            "together. **Lowest 20%** is a ranking, not proof that a tower is faulty."
        )

    columns = {
        "tower_id": "Tower",
        "city": "City",
        "performance_score": "Score",
        "uptime_pct": "Uptime (%)",
        "outage_count": "Outages",
        "alert_count": "Alerts",
    }
    labels = {c: n for c, n in columns.items() if c in data.columns}
    ranked = data.dropna(subset=["rank"]).sort_values("rank", kind="stable")
    left, right = st.columns(2)
    with left:
        st.subheader("Top 10 towers")
        render_table(
            ranked.head(10), labels,
            count_columns=("outage_count", "alert_count"),
            decimal_columns=("performance_score", "uptime_pct"),
            alt="Ten best performing towers",
        )
    with right:
        st.subheader("Lowest 10 towers")
        render_table(
            ranked.tail(10).iloc[::-1], labels,
            count_columns=("outage_count", "alert_count"),
            decimal_columns=("performance_score", "uptime_pct"),
            alt="Ten lowest ranked towers",
        )

    figure = px.histogram(
        data.dropna(subset=["performance_score"]),
        x="performance_score",
        nbins=20,
        color="tier",
        color_discrete_map={"Best": "#2e8b57", "Okay": "#8a94a0", "Lowest 20%": "#c0392b"},
        category_orders={"tier": ["Best", "Okay", "Lowest 20%"]},
        labels={"performance_score": "Performance score", "tier": "Tier"},
    )
    figure.update_layout(margin={"t": 10, "b": 10}, yaxis_title="Towers")
    _show_chart(figure, "tower_score_histogram", "Distribution of tower performance scores")


def render() -> None:
    st.title("Towers", icon=":material/cell_tower:")
    st.caption("Status and performance across the tower network.")
    towers = _load_tower_table()
    if towers.empty:
        st.info(NO_DATA)
        return
    render_kpis(tower_kpi_values(towers))

    status_tab, performance_tab = st.tabs(["Status", "Performance"])
    with status_tab:
        _render_status(towers)
    with performance_tab:
        _render_performance(towers)