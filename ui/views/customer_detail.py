from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st
from plotly.subplots import make_subplots
import plotly.graph_objects as go

from ui.data import load_customer_rows, load_ranked_customers, score_as_of_text
from ui.views._components import (
    BADGE_ICONS,
    display_text,
    format_count,
    format_percent,
    render_table,
    style_plotly_figure,
)

NO_DATA = "Data not available yet"
GREEN, AMBER, RED, GREY = "#2e8b57", "#e08e0b", "#c0392b", "#8a94a0"


def _show_chart(figure, key: str, alt: str) -> None:
    style_plotly_figure(figure)
    try:
        st.plotly_chart(figure, key=key, width="stretch", alt=alt)
    except TypeError:  # purane Streamlit mein alt ya width nahi hota
        st.plotly_chart(figure, key=key)


def _date_text(value: object) -> str:
    if value is None or pd.isna(value):
        return "N/A"
    return pd.Timestamp(value).strftime("%Y-%m-%d")


def _zone_text(zone: str) -> str:
    return f"{BADGE_ICONS.get(zone.upper(), '')} {zone}".strip()


def _sentence(customer: pd.Series, journey_row: pd.Series | None) -> str:
    status = str(customer.get("current_status", "")).upper()
    zone = str(customer.get("zone", "")).upper()
    probability = customer.get("churn_probability")
    if status == "CHURNED":
        return "This customer has **churned** (left for good)."
    if status == "SUSPENDED":
        return "This customer is **suspended**: no usage for 14 days. They may still come back."
    came_back = journey_row is not None and bool(journey_row.get("is_reactivated", False))
    prefix = "Active, and came back after an earlier suspension. " if came_back else "Active. "
    if zone in ("RED", "AMBER", "GREEN") and pd.notna(probability):
        meaning = {
            "RED": "among the riskiest 10% of active customers",
            "AMBER": "in the next 20% for risk",
            "GREEN": "in the lower-risk 70%",
        }[zone]
        return f"{prefix}Churn probability **{float(probability):.0%}**, {meaning} ({zone})."
    score_as_of = score_as_of_text(customer.get("score_as_of"))
    return prefix + (
        "Not scored: this customer joined after the scoring date "
        f"({score_as_of})."
    )


# ------------------------------------------------------------------ tabs
def _render_profile(customer: pd.Series, journey_row: pd.Series | None) -> None:
    st.info(_sentence(customer, journey_row))
    zone = str(customer.get("zone", "NOT_SCORED"))
    with st.container(border=True):
        top = st.columns(4)
        top[0].metric("City", display_text(customer.get("city")), border=True)
        top[1].metric("Segment", display_text(customer.get("segment")), border=True)
        top[2].metric("ARPU band", display_text(customer.get("arpu_band")), border=True)
        top[3].metric("Device", display_text(customer.get("device_type")), border=True)
        bottom = st.columns(4)
        bottom[0].metric("Signed up", _date_text(customer.get("signup_date")), border=True)
        bottom[1].metric("Status", display_text(customer.get("current_status")), border=True)
        bottom[2].metric("Zone", _zone_text(zone), border=True)
        bottom[3].metric(
            "Churn probability", format_percent(customer.get("churn_probability")), border=True
        )

    st.subheader("Journey")
    if journey_row is None:
        st.info(NO_DATA)
        return
    columns = st.columns(3)
    columns[0].metric("Times suspended", format_count(journey_row.get("times_suspended")), border=True)
    columns[1].metric("Times came back", format_count(journey_row.get("times_reactivated")), border=True)
    columns[2].metric("Churned on", _date_text(journey_row.get("churned_date")), border=True)


def _render_activity(customer_id: str) -> None:
    daily = load_customer_rows("customer_daily_30d", customer_id)
    if daily.empty or "event_date" not in daily.columns:
        st.info(NO_DATA)
        return
    daily = daily.copy()
    daily["event_date"] = pd.to_datetime(daily["event_date"], errors="coerce")
    daily = daily.dropna(subset=["event_date"]).sort_values("event_date")
    if daily.empty:
        st.info(NO_DATA)
        return

    st.subheader("Data usage and spend")
    figure = make_subplots(specs=[[{"secondary_y": True}]])
    if "data_mb" in daily.columns:
        figure.add_trace(
            go.Scatter(x=daily["event_date"], y=daily["data_mb"], mode="lines",
                       name="Data (MB)", line={"color": GREEN}),
            secondary_y=False,
        )
    if "spend" in daily.columns:
        figure.add_trace(
            go.Scatter(x=daily["event_date"], y=daily["spend"], mode="lines",
                       name="Spend (PKR)", line={"color": AMBER}),
            secondary_y=True,
        )
    figure.update_layout(legend_title_text="", margin={"t": 10, "b": 10})
    figure.update_yaxes(title_text="Data (MB)", secondary_y=False)
    figure.update_yaxes(title_text="Spend (PKR)", secondary_y=True)
    _show_chart(figure, f"customer_usage_{customer_id}", "Daily data usage and spend")

    left, right = st.columns(2)
    for column, field, title, color in (
        (left, "recharge_amount", "Recharge (PKR)", GREEN),
        (right, "dropped_calls", "Dropped calls", RED),
    ):
        with column:
            st.subheader(title)
            if field not in daily.columns:
                st.info(NO_DATA)
                continue
            bar = px.bar(
                daily, x="event_date", y=field,
                labels={"event_date": "Date", field: title},
                color_discrete_sequence=[color],
            )
            bar.update_layout(margin={"t": 10, "b": 10})
            _show_chart(bar, f"customer_{field}_{customer_id}", title)
    st.caption("Only days with activity or a recharge appear.")


def _render_towers(customer_id: str) -> None:
    towers = load_customer_rows("customer_tower_serving", customer_id)
    if towers.empty or "tower_id" not in towers.columns:
        st.info(NO_DATA)
        return
    st.subheader("Which towers served this customer")
    if "share" in towers.columns:
        towers = towers.sort_values("share", ascending=False)
        figure = px.bar(
            towers, x="tower_id", y="share",
            labels={"tower_id": "Tower", "share": "Share of service"},
            color_discrete_sequence=[GREY],
        )
        figure.update_layout(yaxis_tickformat=".0%", margin={"t": 10, "b": 10})
        _show_chart(figure, f"customer_towers_{customer_id}", "Share of service by tower")
    render_table(
        towers,
        {"tower_id": "Tower", "bands_served_30d": "Time slots served (30 days)", "share": "Share"},
        count_columns=("bands_served_30d",),
        percent_columns=("share",),
        alt="Towers serving this customer",
    )
    st.caption("A customer usually uses their home tower, and sometimes a neighbouring one.")


def _render_offers(customer_id: str) -> None:
    offers = load_customer_rows("customer_offers", customer_id)
    if offers.empty:
        st.info("No offers were sent to this customer.")
        return
    st.subheader("Offers this customer received")
    render_table(
        offers.sort_values("sent_date", ascending=False) if "sent_date" in offers.columns else offers,
        {
            "offer_type": "Offer",
            "group": "Group",
            "sent_date": "Sent on",
            "final_action": "Outcome",
        },
        alt="Offers sent to this customer and the outcome",
    )
    st.caption("Group: treatment received offers, control was held out. Outcome: accepted, expired or held.")


def render() -> None:
    st.title("Customer detail", icon=":material/person_search:")
    st.caption("One customer: who they are, what they did in the last 30 days, and their offers.")
    customers = load_ranked_customers()
    if customers.empty or "customer_id" not in customers.columns:
        st.info(NO_DATA)
        return

    current = st.session_state.get("selected_customer_id") or ""
    typed = st.text_input(
        "Customer ID",
        value=current,
        placeholder="C0001204",
        help="Type an ID, or open a customer from the Customers page.",
    ).strip().upper()
    if not typed:
        st.info("Enter a customer ID, or open a customer from the Customers page.")
        return
    rows = customers.loc[customers["customer_id"].astype("string").eq(typed)]
    if rows.empty:
        st.warning(f"No customer with ID {typed}.")
        return
    st.session_state["selected_customer_id"] = typed
    customer = rows.iloc[0]

    journey = load_customer_rows("customer_journey", typed)
    journey_row = journey.iloc[-1] if not journey.empty else None

    profile_tab, activity_tab, tower_tab, offer_tab = st.tabs(
        ["Profile", "Activity (30 days)", "Towers", "Offers"]
    )
    with profile_tab:
        _render_profile(customer, journey_row)
    with activity_tab:
        _render_activity(typed)
    with tower_tab:
        _render_towers(typed)
    with offer_tab:
        _render_offers(typed)
    score_as_of = (
        score_as_of_text(customer.get("score_as_of"))
        if "score_as_of" in customer
        else "score date unavailable"
    )
    st.caption(f"Zones are rank-based on the {score_as_of} churn scores.")