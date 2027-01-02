from __future__ import annotations

from collections.abc import Mapping, Sequence

import pandas as pd
import plotly.graph_objects as go
import streamlit as st

from ui.settings import (
    DARK_CHART_GRID,
    DARK_TEXT,
    LIGHT_CHART_GRID,
    LIGHT_TEXT,
)

DEFAULT_MAX_ROWS = 500


def style_plotly_figure(figure: go.Figure) -> None:
    is_dark = st.context.theme.type == "dark"
    text_color = DARK_TEXT if is_dark else LIGHT_TEXT
    grid_color = DARK_CHART_GRID if is_dark else LIGHT_CHART_GRID
    figure.update_layout(
        paper_bgcolor="rgba(0, 0, 0, 0)",
        plot_bgcolor="rgba(0, 0, 0, 0)",
        font_color=text_color,
        xaxis={"gridcolor": grid_color, "zerolinecolor": grid_color},
        yaxis={"gridcolor": grid_color, "zerolinecolor": grid_color},
    )


# Emoji escape codes mein: file ke encoding par depend nahi karte.
_RED = "\U0001F534"
_AMBER = "\U0001F7E0"
_GREEN = "\U0001F7E2"
_YELLOW = "\U0001F7E1"
_BLACK = "\u26AB"
_WHITE = "\u26AA"

BADGE_ICONS = {
    "RED": _RED,
    "HIGH": _RED,
    "CHURNED": _RED,
    "OPEN": _RED,
    "ALERT_HIGH": _RED,
    "AMBER": _AMBER,
    "MEDIUM": _AMBER,
    "SUSPENDED": _AMBER,
    "ACKNOWLEDGED": _AMBER,
    "ALERT_MEDIUM": _AMBER,
    "GREEN": _GREEN,
    "LOW": _GREEN,
    "ACTIVE": _GREEN,
    "WORKING": _GREEN,
    "RESOLVED": _GREEN,
    "ALERT_LOW": _YELLOW,
    "DOWN": _BLACK,
    "NOT_SCORED": _WHITE,
}


def render_kpis(values: Mapping[str, str]) -> None:
    if not values:
        return
    items = list(values.items())
    for start in range(0, len(items), 3):
        row = items[start : start + 3]
        for column, (label, value) in zip(st.columns(len(row)), row):
            column.metric(label, value, border=True)


def choice_control(label: str, options: Sequence[str], key: str) -> str:
    if not options:
        return "All"
    if hasattr(st, "segmented_control"):
        value = st.segmented_control(
            label,
            list(options),
            default=options[0],
            key=key,
            width="stretch",
            wrap=True,
        )
    else:
        value = st.radio(label, list(options), key=key, horizontal=True)
    return value or options[0]


def render_table(
    frame: pd.DataFrame,
    labels: Mapping[str, str],
    *,
    alt: str,
    badge_columns: Sequence[str] = (),
    count_columns: Sequence[str] = (),
    percent_columns: Sequence[str] = (),
    decimal_columns: Sequence[str] = (),
    datetime_columns: Sequence[str] = (),
    max_rows: int | None = DEFAULT_MAX_ROWS,
) -> None:
    """Read-only table. Numbers numbers hi rehte hain, isliye sorting sahi chalti hai."""
    total = len(frame)
    if max_rows is not None and total > max_rows:
        frame = frame.head(max_rows)
        st.caption(f"Showing the first {max_rows:,} of {total:,} rows.")

    shown = frame.reindex(columns=list(labels)).rename(columns=labels)
    config = {}
    for source, label in labels.items():
        series = shown[label]
        if source in badge_columns:
            shown[label] = series.map(_badge)
            config[label] = st.column_config.TextColumn(label)
        elif source in count_columns:
            shown[label] = pd.to_numeric(series, errors="coerce")
            config[label] = st.column_config.NumberColumn(label, format="localized")
        elif source in percent_columns:
            shown[label] = pd.to_numeric(series, errors="coerce")
            config[label] = st.column_config.NumberColumn(label, format="percent")
        elif source in decimal_columns:
            shown[label] = pd.to_numeric(series, errors="coerce")
            config[label] = st.column_config.NumberColumn(label, format="%.1f")
        elif source in datetime_columns:
            shown[label] = pd.to_datetime(series, errors="coerce")
            config[label] = st.column_config.DatetimeColumn(
                label, format="YYYY-MM-DD HH:mm"
            )
        else:
            shown[label] = series.map(display_text)
            config[label] = st.column_config.TextColumn(label)

    options = {"column_config": config, "hide_index": True, "width": "stretch"}
    try:
        st.dataframe(shown, alt=alt, **options)
    except TypeError:  # purane Streamlit mein alt nahi hota
        st.dataframe(shown, **options)


def display_text(value: object) -> str:
    if isinstance(value, (list, tuple, set)) or hasattr(value, "tolist"):
        items = value.tolist() if hasattr(value, "tolist") else list(value)
        if not isinstance(items, list):
            items = [items]
        return ", ".join(str(item) for item in items) if items else "N/A"
    return "N/A" if value is None or pd.isna(value) else str(value)


def format_count(value: object) -> str:
    if value is None or pd.isna(value):
        return "N/A"
    return f"{int(value):,}"


def format_percent(value: object) -> str:
    if value is None or pd.isna(value):
        return "N/A"
    return f"{float(value):.1%}"


def format_decimal(value: object) -> str:
    if value is None or pd.isna(value):
        return "N/A"
    return f"{float(value):,.1f}"


def format_datetime(value: object) -> str:
    if value is None or pd.isna(value):
        return "N/A"
    return pd.Timestamp(value).strftime("%Y-%m-%d %H:%M")


def _badge(value: object) -> str:
    text = display_text(value)
    return f"{BADGE_ICONS.get(text.upper(), _WHITE)} {text}"