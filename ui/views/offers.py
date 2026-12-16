from __future__ import annotations

import pandas as pd
import plotly.express as px
import streamlit as st

from ui.data import load_json, load_parquet, offers_uplift_table
from ui.settings import BOTTLE
from ui.views._components import (
    choice_control,
    format_count,
    format_percent,
    render_kpis,
    render_table,
    style_plotly_figure,
)

NO_DATA = "Data not available yet"
GOOD, BAD, NEUTRAL = "#2e8b57", "#c0392b", "#8a94a0"
RESULT_COLORS = {"Better": GOOD, "Worse": BAD, "No clear effect": NEUTRAL}
MARKDOWN_COLORS = {"Better": "green", "Worse": "red", "No clear effect": "gray"}

# (label, column key, unit, scale, higher is better)
OUTCOMES = (
    ("Recharge in 7 days", "recharge_amount_7d", "PKR", 1.0, True),
    ("Spend in 14 days", "spend_14d", "PKR", 1.0, True),
    ("Churn within 30 days", "churned_30d", "percentage points", 100.0, False),
)


def _show_chart(figure, key: str, alt: str) -> None:
    style_plotly_figure(figure)
    try:
        st.plotly_chart(figure, key=key, width="stretch", alt=alt)
    except TypeError:  # purane Streamlit mein alt ya width nahi hota
        st.plotly_chart(figure, key=key)


def _number(value: object) -> float | None:
    try:
        number = float(value)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    return None if pd.isna(number) else number


def _verdict(low: float | None, high: float | None, higher_is_better: bool) -> str:
    if low is None or high is None:
        return "N/A"
    if low <= 0 <= high:
        return "No clear effect"
    return "Better" if (low > 0) == higher_is_better else "Worse"


def _stats(row, key: str, scale: float):
    values = [_number(row.get(name)) for name in (f"uplift_{key}", f"ci_{key}_low", f"ci_{key}_high")]
    if any(value is None for value in values):
        return None
    return tuple(value * scale for value in values)


# --------------------------------------------------------------- summary
def _render_summary(analysis: dict) -> None:
    overall = analysis.get("overall") or {}
    render_kpis(
        {
            "Offers analysed": format_count(analysis.get("eligible_offer_count")),
            "Acceptance rate": format_percent(_number(overall.get("acceptance_rate"))),
            "Offered (treatment)": format_count(_number(overall.get("n_treatment"))),
            "Held out (control)": format_count(_number(overall.get("n_control"))),
        }
    )

    st.subheader("Did offers change customer behaviour?")
    verdicts = []
    for label, key, unit, scale, higher_is_better in OUTCOMES:
        stats = _stats(overall, key, scale)
        if stats is None:
            st.markdown(f"- **{label}:** {NO_DATA}")
            continue
        uplift, low, high = stats
        verdict = _verdict(low, high, higher_is_better)
        verdicts.append(verdict)
        st.markdown(
            f"- **{label}:** {uplift:+.1f} {unit} compared with control "
            f"(likely range {low:+.1f} to {high:+.1f}) \u2192 "
            f":{MARKDOWN_COLORS.get(verdict, 'gray')}[**{verdict}**]"
        )
    if verdicts and all(verdict == "No clear effect" for verdict in verdicts):
        st.info(
            "**Bottom line:** offers did not clearly change recharge, spend or churn. "
            "Sending offers to everyone is not paying for itself. Target the customers "
            "the churn model marks RED instead, and measure again."
        )
    elif verdicts:
        st.info("**Bottom line:** some effects are clear. See the details by offer type.")

    with st.expander("What are treatment and control?"):
        st.write(
            "Treatment customers received offers. Control customers were deliberately "
            "held out (about 10%) so we can see what would have happened without an "
            "offer. The difference between the two groups is the real effect of the offer."
        )
        st.write(
            "A result is **clear** only when its 95% range stays on one side of zero."
        )
    st.caption(
        "Limitation: each offer is counted as a separate observation, even when one "
        "customer got several, so the ranges are a little tighter than they should be. "
        "The data is synthetic."
    )


# ---------------------------------------------------------- by offer type
def _render_acceptance(data: pd.DataFrame) -> None:
    st.subheader("How many people accept?")
    if data.empty or not {"offer_type", "acceptance_rate"}.issubset(data.columns):
        st.info(NO_DATA)
        return
    chart = data.copy()
    chart["acceptance_rate"] = pd.to_numeric(chart["acceptance_rate"], errors="coerce")
    chart = chart.dropna(subset=["acceptance_rate"]).sort_values("acceptance_rate")
    if chart.empty:
        st.info(NO_DATA)
        return
    figure = px.bar(
        chart,
        x="acceptance_rate",
        y="offer_type",
        orientation="h",
        text=chart["acceptance_rate"].map(format_percent),
        labels={"offer_type": "Offer type", "acceptance_rate": "Acceptance rate"},
        color_discrete_sequence=[BOTTLE],
    )
    figure.update_layout(xaxis_tickformat=".0%", margin={"t": 10, "b": 10})
    _show_chart(figure, "offer_acceptance", "Acceptance rate by offer type")


def _render_outcome(data: pd.DataFrame, label: str, key: str, unit: str, scale: float, higher_is_better: bool) -> None:
    columns = ["offer_type", f"uplift_{key}", f"ci_{key}_low", f"ci_{key}_high"]
    if data.empty or not set(columns).issubset(data.columns):
        st.info(NO_DATA)
        return
    uplift, low, high = columns[1:]
    chart = data[columns].copy()
    for column in columns[1:]:
        chart[column] = pd.to_numeric(chart[column], errors="coerce") * scale
    chart = chart.dropna(subset=columns[1:])
    if chart.empty:
        st.info(NO_DATA)
        return
    chart["Result"] = [
        _verdict(lo, hi, higher_is_better) for lo, hi in zip(chart[low], chart[high])
    ]
    chart["plus"] = (chart[high] - chart[uplift]).clip(lower=0)
    chart["minus"] = (chart[uplift] - chart[low]).clip(lower=0)
    figure = px.bar(
        chart.sort_values(uplift),
        x=uplift,
        y="offer_type",
        orientation="h",
        color="Result",
        color_discrete_map=RESULT_COLORS,
        error_x="plus",
        error_x_minus="minus",
        labels={uplift: f"Difference vs control ({unit})", "offer_type": "Offer type"},
    )
    figure.add_vline(x=0, line_dash="dash", line_color="#64748b")
    figure.update_layout(margin={"t": 10, "b": 10})
    _show_chart(figure, f"offer_uplift_{key}", f"Difference vs control for {label}")
    direction = "Lower is better." if not higher_is_better else "Higher is better."
    st.caption(f"{direction} Whiskers show the 95% range. Grey means no clear effect.")


def _verdict_table(data: pd.DataFrame) -> None:
    st.subheader("Did it work?")
    if data.empty or "offer_type" not in data.columns:
        st.info(NO_DATA)
        return
    rows = []
    for _, row in data.iterrows():
        entry = {"offer_type": row["offer_type"]}
        for _, key, _, scale, higher_is_better in OUTCOMES:
            stats = _stats(row, key, scale)
            entry[key] = "N/A" if stats is None else _verdict(stats[1], stats[2], higher_is_better)
        entry["n_treatment"] = row.get("n_treatment")
        entry["n_control"] = row.get("n_control")
        rows.append(entry)
    render_table(
        pd.DataFrame(rows),
        {
            "offer_type": "Offer type",
            "recharge_amount_7d": "Recharge (7 days)",
            "spend_14d": "Spend (14 days)",
            "churned_30d": "Churn (30 days)",
            "n_treatment": "Offered",
            "n_control": "Held out",
        },
        count_columns=("n_treatment", "n_control"),
        alt="Verdict per offer type and outcome",
    )


def _render_by_type(data: pd.DataFrame) -> None:
    _render_acceptance(data)
    st.subheader("What changed after the offer?")
    labels = [outcome[0] for outcome in OUTCOMES]
    chosen = choice_control("Outcome", labels, "offers_outcome")
    label, key, unit, scale, higher_is_better = next(o for o in OUTCOMES if o[0] == chosen)
    _render_outcome(data, label, key, unit, scale, higher_is_better)
    _verdict_table(data)


# ---------------------------------------------------------------- details
def _render_group_churn() -> None:
    churn = load_parquet("group_churn")
    if churn.empty or not {"offer_group", "customers", "churned"}.issubset(churn.columns):
        return
    churn = churn.copy()
    churn["churn_rate"] = pd.to_numeric(churn["churned"], errors="coerce") / pd.to_numeric(
        churn["customers"], errors="coerce"
    )
    churn = churn.dropna(subset=["churn_rate"])
    if churn.empty:
        return
    st.subheader("Churn rate by group")
    figure = px.bar(
        churn,
        x="offer_group",
        y="churn_rate",
        color="offer_group",
        color_discrete_map={"treatment": BOTTLE, "control": NEUTRAL},
        labels={"offer_group": "Group", "churn_rate": "Churn rate"},
    )
    figure.update_layout(yaxis_tickformat=".1%", margin={"t": 10, "b": 10}, showlegend=False)
    _show_chart(figure, "offer_group_churn", "Churn rate for treatment and control")
    st.caption("From the customer-level group summary.")


def _render_details(data: pd.DataFrame) -> None:
    st.subheader("Group sizes by offer type")
    if data.empty:
        st.info(NO_DATA)
    else:
        render_table(
            data,
            {"offer_type": "Offer type", "n_treatment": "Offered", "n_control": "Held out"},
            count_columns=("n_treatment", "n_control"),
            alt="Treatment and control group sizes by offer type",
        )
    _render_group_churn()


def render() -> None:
    st.title("Offers", icon=":material/local_offer:")
    st.caption(
        "Did sending offers change what customers do? Customers who got offers are "
        "compared with similar customers who were held out."
    )
    analysis = load_json("offers_analysis.json")
    if analysis is None:
        st.info("Offers results: " + NO_DATA)
        return
    data = offers_uplift_table(analysis, load_parquet("offers_summary"))

    summary_tab, type_tab, detail_tab = st.tabs(["Summary", "By offer type", "Details"])
    with summary_tab:
        _render_summary(analysis)
    with type_tab:
        _render_by_type(data)
    with detail_tab:
        _render_details(data)