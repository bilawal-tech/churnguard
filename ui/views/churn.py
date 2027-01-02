from __future__ import annotations

from typing import Any

import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st

from ui.data import (
    load_csv,
    load_json,
    load_parquet,
    load_ranked_customers,
    score_as_of_text,
)
from ui.settings import BOTTLE
from ui.views._components import (
    format_count,
    format_percent,
    render_kpis,
    render_table,
    style_plotly_figure,
)

ZONE_COLORS = {"RED": "#c0392b", "AMBER": "#e08e0b", "GREEN": "#2e8b57"}
BAR_COLOR = BOTTLE
NO_DATA = "Data not available yet"
HIDDEN_FEATURES = r"churn_reason|at_risk|inactivity_days"


def _show_chart(figure: go.Figure, key: str, alt: str) -> None:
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


def _model_numbers(metrics: dict[str, Any] | None) -> dict[str, Any]:
    if not metrics:
        return {}
    selected = (metrics.get("models") or {}).get(metrics.get("selected_model"), {})
    top = selected.get("top_10_percent") or metrics.get("top_10_percent") or {}
    counts = (metrics.get("class_counts") or {}).get("all") or {}
    training_total = sum(int(value) for value in counts.values()) if counts else None
    churned = counts.get("1", counts.get(1))
    base_rate = (
        int(churned) / training_total
        if training_total and churned is not None
        else None
    )
    precision = _number(top.get("precision"))
    return {
        "model": metrics.get("selected_model"),
        "auc": _number(selected.get("roc_auc")),
        "pr_auc": _number(selected.get("pr_auc")),
        "precision": precision,
        "recall": _number(top.get("recall")),
        "scored": metrics.get("scoring_customer_count", training_total),
        "base_rate": base_rate,
        "lift": (precision / base_rate) if precision is not None and base_rate else None,
    }


def _text(value: float | None, formatter) -> str:
    return "N/A" if value is None else formatter(value)


def _matrix_values(metrics: dict[str, Any] | None) -> tuple[int, int, int, int] | None:
    matrix = metrics.get("confusion_matrix") if metrics else None
    try:
        (tn, fp), (fn, tp) = matrix
        return int(tn), int(fp), int(fn), int(tp)
    except (TypeError, ValueError):
        return None


def _pretty_feature(name: object) -> str:
    text = str(name)
    for prefix in ("numeric__", "categorical__", "remainder__"):
        if text.startswith(prefix):
            text = text[len(prefix):]
    return text.replace("_", " ").strip().capitalize()


# ------------------------------------------------------------------ tabs
def _render_summary(numbers: dict[str, Any], score_as_of: str) -> None:
    st.caption(
        "Which customers are most likely to leave, and how far can we trust the model?"
    )
    render_kpis(
        {
            "Model score (ROC-AUC)": _text(numbers.get("auc"), lambda v: f"{v:.2f}"),
            "Hit rate in riskiest 10%": _text(numbers.get("precision"), format_percent),
            "Better than random by": _text(numbers.get("lift"), lambda v: f"{v:.1f}x"),
            "Customers scored": _text(numbers.get("scored"), format_count),
        }
    )
    precision = numbers.get("precision")
    base_rate = numbers.get("base_rate")
    lift = numbers.get("lift")
    if precision is not None and base_rate is not None and lift is not None:
        st.info(
            f"**In plain words:** the model ranks customers by churn risk. Among the "
            f"10% it scores riskiest, **{precision:.0%}** really churned, compared with "
            f"**{base_rate:.0%}** for an average customer. That is **{lift:.1f}x** better "
            f"than picking customers at random."
        )
    else:
        st.info(NO_DATA)
    st.markdown(
        "**How good is that?** A ROC-AUC of 0.5 is a coin flip and 1.0 is perfect. "
        "This model is modest. Most churn in the simulated data comes from price and "
        "competitor offers, which customer behaviour cannot predict well."
    )
    st.caption(
        f"Scores are from {score_as_of} (active customers on that day, "
        "60-day outlook). "
        "The data is synthetic."
    )


def _render_confusion_matrix(metrics: dict[str, Any] | None) -> None:
    st.subheader("Right and wrong calls")
    values = _matrix_values(metrics)
    if values is None:
        st.info(NO_DATA)
        return
    tn, fp, fn, tp = values
    labels = ["Stayed", "Churned"]
    figure = go.Figure(
        data=go.Heatmap(
            z=[[tn, fp], [fn, tp]],
            x=[f"Predicted: {label}" for label in labels],
            y=[f"Actual: {label}" for label in labels],
            text=[[tn, fp], [fn, tp]],
            texttemplate="%{text:,}",
            colorscale="Blues",
            showscale=False,
        )
    )
    figure.update_layout(margin={"t": 10, "b": 10})
    _show_chart(figure, "churn_confusion_matrix", "Actual versus predicted churn counts")
    st.write(
        f"On the held-out test customers, **{tp + fn:,}** really churned. "
        f"The model caught **{tp:,}** and missed **{fn:,}**. "
        f"It also flagged **{fp:,}** customers who stayed."
    )
    st.caption(
        "This uses a 0.5 cut-off, which flags many customers. To decide whom to "
        "contact, use the ranking and the RED, AMBER, GREEN zones instead."
    )


def _render_feature_importance() -> None:
    st.subheader("What drives the score")
    features = load_csv("churn_feature_importance.csv")
    if features.empty or not {"feature", "importance"}.issubset(features.columns):
        st.info(NO_DATA)
        return
    features = features.loc[
        ~features["feature"].astype("string").str.contains(HIDDEN_FEATURES, case=False, na=False)
    ].copy()
    features["importance"] = pd.to_numeric(features["importance"], errors="coerce")
    features = features.dropna(subset=["importance"]).nlargest(15, "importance")
    if features.empty:
        st.info(NO_DATA)
        return
    features["Feature"] = features["feature"].map(_pretty_feature)
    figure = px.bar(
        features.sort_values("importance"),
        x="importance",
        y="Feature",
        orientation="h",
        color_discrete_sequence=[BAR_COLOR],
        labels={"importance": "Importance"},
    )
    figure.update_layout(margin={"t": 10, "b": 10})
    _show_chart(figure, "churn_feature_importance", "Top 15 features by importance")
    st.caption("Longer bar means the model relies on that signal more. Top 15 shown.")


def _render_quality(metrics: dict[str, Any] | None, numbers: dict[str, Any]) -> None:
    _render_confusion_matrix(metrics)
    _render_feature_importance()
    with st.expander("Technical details"):
        st.write(f"Model: {numbers.get('model') or 'N/A'}")
        st.write(f"ROC-AUC: {_text(numbers.get('auc'), lambda v: f'{v:.3f}')}")
        st.write(f"PR-AUC: {_text(numbers.get('pr_auc'), lambda v: f'{v:.3f}')}")
        st.write(
            f"Share of all churners found in the riskiest 10%: "
            f"{_text(numbers.get('recall'), format_percent)}"
        )
        st.write(
            "ROC-AUC measures how well churners are ranked above stayers. "
            "PR-AUC is the same idea but stricter when churners are rare."
        )


def _render_risk() -> None:
    st.caption(
        "Zones rank scored active customers by churn probability: the top 10% are "
        "RED, the next 20% are AMBER, and the rest are GREEN."
    )
    customers = load_ranked_customers()
    needed = {"current_status", "churn_probability", "zone"}
    if customers.empty or not needed.issubset(customers.columns):
        st.info(NO_DATA)
        return
    customers = customers.copy()
    customers["churn_probability"] = pd.to_numeric(customers["churn_probability"], errors="coerce")
    scored = customers.loc[
        customers["current_status"].astype("string").str.upper().eq("ACTIVE")
        & customers["churn_probability"].notna()
        & customers["zone"].isin(list(ZONE_COLORS))
    ]
    if scored.empty:
        st.info(NO_DATA)
        return

    counts = scored["zone"].value_counts()
    render_kpis(
        {
            "RED (highest risk)": format_count(counts.get("RED", 0)),
            "AMBER": format_count(counts.get("AMBER", 0)),
            "GREEN (lowest risk)": format_count(counts.get("GREEN", 0)),
        }
    )

    st.subheader("How risk is spread")
    chart_data = scored.assign(**{"Churn probability (%)": scored["churn_probability"] * 100})
    figure = px.histogram(
        chart_data,
        x="Churn probability (%)",
        color="zone",
        nbins=40,
        color_discrete_map=ZONE_COLORS,
        category_orders={"zone": list(ZONE_COLORS)},
        labels={"zone": "Zone"},
    )
    figure.update_layout(margin={"t": 10, "b": 10}, yaxis_title="Customers")
    _show_chart(figure, "churn_probability_histogram", "Customers by churn probability and zone")

    st.subheader("50 highest-risk customers")
    top = scored.sort_values("churn_probability", ascending=False, kind="stable").head(50)
    render_table(
        top,
        {
            "customer_id": "Customer",
            "city": "City",
            "segment": "Segment",
            "churn_probability": "Churn probability",
            "zone": "Zone",
        },
        badge_columns=("zone",),
        percent_columns=("churn_probability",),
        alt="50 highest-risk active customers",
    )
    st.caption("Open Customer Detail from the sidebar to see one customer's history.")


def render() -> None:
    st.title("Churn", icon=":material/monitoring:")
    st.caption("Churn model performance and customers at risk.")
    metrics = load_json("churn_metrics.json")
    if metrics is None:
        st.info("Churn model results: " + NO_DATA)
    numbers = _model_numbers(metrics)
    score_rows = load_parquet("churn_scores", columns=("score_as_of",))
    score_as_of = (
        score_as_of_text(score_rows["score_as_of"].iloc[0])
        if not score_rows.empty and "score_as_of" in score_rows.columns
        else "score date unavailable"
    )

    summary_tab, quality_tab, risk_tab = st.tabs(
        ["Summary", "How good is the model", "Customers at risk"]
    )
    with summary_tab:
        _render_summary(numbers, score_as_of)
    with quality_tab:
        _render_quality(metrics, numbers)
    with risk_tab:
        _render_risk()