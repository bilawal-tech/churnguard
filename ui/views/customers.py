from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from ui.data import (
    city_summary_with_ranked_zones,
    load_parquet,
    load_ranked_customers,
    score_as_of_text,
)
from ui.views._components import (
    choice_control,
    format_count,
    format_percent,
    render_kpis,
    render_table,
    style_plotly_figure,
)
from ui.zones import zone_probability_summary

NO_DATA = "Data not available yet"
ZONE_OPTIONS = ("All", "RED", "AMBER", "GREEN", "SUSPENDED", "CHURNED", "NOT_SCORED")
ZONE_COLORS = {
    "RED": "#c0392b",
    "AMBER": "#e08e0b",
    "GREEN": "#2e8b57",
    "SUSPENDED": "#b9770e",
    "CHURNED": "#7f8c8d",
    "NOT_SCORED": "#bdc3c7",
}


def _show_chart(figure, key: str, alt: str) -> None:
    style_plotly_figure(figure)
    try:
        st.plotly_chart(figure, key=key, width="stretch", alt=alt)
    except TypeError:  # purane Streamlit mein alt ya width nahi hota
        st.plotly_chart(figure, key=key)


def _kpis(customers: pd.DataFrame, journey: pd.DataFrame) -> dict[str, str]:
    status = (
        customers["current_status"].astype("string").str.upper()
        if "current_status" in customers.columns
        else pd.Series(index=customers.index, dtype="string")
    )
    reactivated = (
        int(journey["is_reactivated"].fillna(False).astype(bool).sum())
        if "is_reactivated" in journey.columns
        else None
    )
    return {
        "All customers": format_count(len(customers)),
        "Active": format_count(int(status.eq("ACTIVE").sum())),
        "Suspended": format_count(int(status.eq("SUSPENDED").sum())),
        "Churned": format_count(int(status.eq("CHURNED").sum())),
        "Came back": "N/A" if reactivated is None else format_count(reactivated),
    }


# ---------------------------------------------------------------- overview
def _render_overview(ranked: pd.DataFrame, journey: pd.DataFrame) -> None:
    st.caption("Where are our customers, and which of them are at risk?")
    render_kpis(_kpis(ranked, journey))
    st.caption(
        "Suspended means no usage for 14 days. Churned means gone for good. "
        "Came back means suspended earlier and then returned."
    )

    with st.expander("How are risk zones decided?"):
        score_as_of = (
            score_as_of_text(ranked["score_as_of"].dropna().iloc[0])
            if "score_as_of" in ranked.columns
            and ranked["score_as_of"].notna().any()
            else "score date unavailable"
        )
        st.write(
            "Zones rank scored active customers by churn probability: the top 10% are "
            "RED, the next 20% are AMBER, and the rest are GREEN. These are relative "
            "groups, not fixed probability bands, so RED can still start at a low "
            "probability when average risk is low (for example, around 10%)."
        )
        probability_summary = zone_probability_summary(ranked)
        if probability_summary is not None:
            red_start, amber_start, active_average = probability_summary
            st.caption(
                f"Right now RED starts at about {format_percent(red_start)} and AMBER "
                f"at about {format_percent(amber_start)}; average active customer: "
                f"{format_percent(active_average)}."
            )
        st.write(
            f"Customers who joined after the scoring date ({score_as_of}) are **NOT_SCORED**."
        )

    summary = load_parquet("customer_city_summary")
    st.subheader("By city")
    if summary.empty:
        st.info("City summary: " + NO_DATA)
    else:
        summary = city_summary_with_ranked_zones(summary, ranked)
        render_table(
            summary,
            {
                "city": "City",
                "customers": "Customers",
                "active": "Active",
                "suspended": "Suspended",
                "churned": "Churned",
                "reactivated": "Came back",
                "churn_rate": "Churn rate",
                "red": "RED",
                "amber": "AMBER",
                "green": "GREEN",
            },
            count_columns=(
                "customers", "active", "suspended", "churned",
                "reactivated", "red", "amber", "green",
            ),
            percent_columns=("churn_rate",),
            alt="Customer totals, status, churn rate and zones by city",
        )

    if {"city", "zone"}.issubset(ranked.columns):
        chart_data = (
            ranked.assign(city=ranked["city"].fillna("Unknown"))
            .groupby(["city", "zone"])
            .size()
            .rename("customers")
            .reset_index()
        )
        figure = px.bar(
            chart_data,
            x="city",
            y="customers",
            color="zone",
            barmode="stack",
            category_orders={"zone": list(ZONE_COLORS)},
            color_discrete_map=ZONE_COLORS,
            labels={"city": "City", "customers": "Customers", "zone": "Zone"},
        )
        figure.update_layout(margin={"t": 10, "b": 10})
        _show_chart(figure, "customer_zones_by_city", "Customers by zone for each city")


# ----------------------------------------------------------- customer list
def _open_customer(ranked: pd.DataFrame, listed_ids: list[str]) -> None:
    st.subheader("Open one customer")
    pick_col, type_col = st.columns(2)
    with pick_col:
        picked = (
            st.selectbox("Pick from the table above", listed_ids, key="customer_pick")
            if listed_ids
            else None
        )
    with type_col:
        typed = st.text_input(
            "Or type a customer ID", placeholder="C0001204", key="customer_typed"
        ).strip().upper()

    if typed and not ranked["customer_id"].astype("string").eq(typed).any():
        st.warning(f"No customer with ID {typed}.")
        typed = ""
    chosen = typed or picked
    if st.button("Open customer detail", icon=":material/arrow_forward:", disabled=not chosen):
        st.session_state["selected_customer_id"] = chosen
        page = st.session_state.get("customer_detail_page")
        if page is not None:
            st.switch_page(page)


def _render_list(ranked: pd.DataFrame) -> None:
    st.caption("Filter the customers, then open one to see their full history.")
    cities = sorted(ranked["city"].dropna().astype(str).unique()) if "city" in ranked.columns else []
    zone = choice_control("Zone", ZONE_OPTIONS, "customer_zone_filter")
    city = choice_control("City", ["All", *cities], "customer_city_filter")

    filtered = ranked
    if zone != "All" and "zone" in filtered.columns:
        filtered = filtered.loc[filtered["zone"].eq(zone)]
    if city != "All" and "city" in filtered.columns:
        filtered = filtered.loc[filtered["city"].eq(city)]

    if filtered.empty:
        st.info("No customers match these filters.")
        return

    probability = (
        pd.to_numeric(filtered["churn_probability"], errors="coerce")
        if "churn_probability" in filtered.columns
        else pd.Series(float("nan"), index=filtered.index)
    )
    table = filtered.assign(_probability=probability).sort_values(
        "_probability", ascending=False, na_position="last", kind="stable"
    )
    st.write(f"**{len(table):,}** customers match. Riskiest first.")
    render_table(
        table,
        {
            "customer_id": "Customer",
            "city": "City",
            "segment": "Segment",
            "arpu_band": "ARPU band",
            "device_type": "Device",
            "zone": "Zone",
            "churn_probability": "Churn probability",
            "current_status": "Status",
        },
        badge_columns=("zone", "current_status"),
        percent_columns=("churn_probability",),
        alt="Customers ordered by churn probability",
    )
    _open_customer(ranked, table["customer_id"].astype(str).head(500).tolist())


def render() -> None:
    st.title("Customers", icon=":material/groups:")
    st.caption("Customer counts, risk zones and churn activity by city.")
    ranked = load_ranked_customers()
    if ranked.empty:
        st.info(NO_DATA)
        return
    journey = load_parquet("customer_journey")

    overview_tab, list_tab = st.tabs(["Overview", "Customer list"])
    with overview_tab:
        _render_overview(ranked, journey)
    with list_tab:
        _render_list(ranked)