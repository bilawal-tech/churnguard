from __future__ import annotations

from datetime import datetime

import pandas as pd
import streamlit as st

from ui import api_client
from ui.data import (
    filter_alerts,
    load_parquet,
    load_ranked_customers,
    sort_impacted_customers,
)
from ui.views._components import (
    BADGE_ICONS,
    choice_control,
    format_count,
    format_percent,
    render_kpis,
    render_table,
)

NO_DATA = "Data not available yet"
SEVERITIES = ("HIGH", "MEDIUM", "LOW")
SEVERITY_ORDER = {name: index for index, name in enumerate(SEVERITIES)}
ACTIVE_STATUSES = ("OPEN", "ACKNOWLEDGED")


def alert_kpi_values(alerts: pd.DataFrame) -> dict[str, str]:
    status = alerts["status"].astype("string").str.upper() if "status" in alerts.columns else None
    severity = alerts["severity"].astype("string").str.upper() if "severity" in alerts.columns else None

    def count(mask: pd.Series | None) -> str:
        return "N/A" if mask is None else f"{int(mask.sum()):,}"

    return {
        "Open": count(status.eq("OPEN") if status is not None else None),
        "Acknowledged": count(status.eq("ACKNOWLEDGED") if status is not None else None),
        "Resolved": count(status.eq("RESOLVED") if status is not None else None),
        "High severity open": count(
            status.eq("OPEN") & severity.eq("HIGH")
            if status is not None and severity is not None
            else None
        ),
    }


def _badge(value: object) -> str:
    text = "N/A" if value is None or pd.isna(value) else str(value)
    return f"{BADGE_ICONS.get(text.upper(), chr(0x26AA))} {text}"


_severity_badge = _badge
_status_badge = _badge


# ----------------------------------------------------------------- data
def _enrich_alerts(alerts: pd.DataFrame) -> None:
    report = load_parquet("tower_alert_report")
    if not report.empty and {"tower_id", "affected_customers_24h"}.issubset(report.columns):
        counts = report.drop_duplicates("tower_id", keep="last").set_index("tower_id")["affected_customers_24h"]
        mapped = alerts["tower_id"].map(counts)
        if "affected_customers_24h" in alerts.columns:
            alerts["affected_customers_24h"] = alerts["affected_customers_24h"].fillna(mapped)
        else:
            alerts["affected_customers_24h"] = mapped

    history = load_parquet("tower_alerts_history")
    if history.empty or "as_of_date" not in alerts.columns:
        return
    if not {"tower_id", "event_date", "reason"}.issubset(history.columns):
        return
    history = history.copy()
    history["_date"] = pd.to_datetime(history["event_date"]).dt.strftime("%Y-%m-%d")
    reasons = (
        history.sort_values("_date", kind="stable")
        .drop_duplicates(["tower_id", "_date"], keep="last")
        .set_index(["tower_id", "_date"])["reason"]
    )
    dates = pd.to_datetime(alerts["as_of_date"], errors="coerce").dt.strftime("%Y-%m-%d")
    found = [reasons.get((tower, date)) for tower, date in zip(alerts["tower_id"], dates)]
    if "reason" in alerts.columns:
        alerts["reason"] = alerts["reason"].where(alerts["reason"].notna(), found)
    else:
        alerts["reason"] = found


def _load_alerts() -> pd.DataFrame | None:
    try:
        rows = api_client.get_alerts()
    except api_client.APIError as exc:
        st.error(str(exc))
        return None
    alerts = pd.DataFrame(rows)
    if alerts.empty:
        return alerts
    alerts = filter_alerts(
        alerts,
        role=st.session_state.get("role"),
        team_id=st.session_state.get("team_id"),
    )
    for column in ("alert_id", "tower_id"):
        if column not in alerts.columns:
            alerts[column] = ""
    for column in ("city", "zone", "reason", "source", "team_id"):
        alerts[column] = alerts[column].fillna("N/A") if column in alerts.columns else "N/A"
    alerts["severity"] = (
        alerts["severity"].astype("string").str.upper().fillna("N/A")
        if "severity" in alerts.columns else "N/A"
    )
    alerts["status"] = (
        alerts["status"].astype("string").str.upper().fillna("N/A")
        if "status" in alerts.columns else "N/A"
    )
    _enrich_alerts(alerts)
    return alerts.reset_index(drop=True)


def _sorted(frame: pd.DataFrame) -> pd.DataFrame:
    order = frame["severity"].map(SEVERITY_ORDER).fillna(len(SEVERITIES))
    affected = (
        pd.to_numeric(frame["affected_customers_24h"], errors="coerce").fillna(0)
        if "affected_customers_24h" in frame.columns
        else pd.Series(0, index=frame.index)
    )
    return (
        frame.assign(_order=order, _affected=affected)
        .sort_values(["_order", "_affected"], ascending=[True, False], kind="stable")
        .drop(columns=["_order", "_affected"])
        .reset_index(drop=True)
    )


# ---------------------------------------------------------------- tables
ALERT_LABELS = {
    "tower_id": "Tower",
    "city": "City",
    "zone": "Zone",
    "severity": "Severity",
    "reason": "Reason",
    "source": "Found by",
    "team_id": "Team",
    "status": "Status",
    "affected_customers_24h": "Customers affected",
}


def _selectable_table(frame: pd.DataFrame, key: str) -> None:
    labels = {column: name for column, name in ALERT_LABELS.items() if column in frame.columns}
    shown = frame.reindex(columns=list(labels)).rename(columns=labels)
    shown["Severity"] = shown["Severity"].map(_badge)
    shown["Status"] = shown["Status"].map(_badge)
    if "Customers affected" in shown.columns:
        shown["Customers affected"] = pd.to_numeric(shown["Customers affected"], errors="coerce")
    config = {
        "Customers affected": st.column_config.NumberColumn("Customers affected", format="localized"),
    }
    event = st.dataframe(
        shown,
        column_config=config,
        hide_index=True,
        width="stretch",
        on_select="rerun",
        selection_mode="single-row",
        key=key,
    )
    rows = tuple(event.selection.rows)
    memory = f"{key}_last_selection"
    if rows and rows != st.session_state.get(memory, ()):
        st.session_state["selected_alert_id"] = str(frame.iloc[rows[0]]["alert_id"])
    st.session_state[memory] = rows


# ---------------------------------------------------------- selected alert
def _update(alert_id: str, status: str, note: str) -> None:
    try:
        api_client.update_alert_status(alert_id, status, note)
    except api_client.APIError as exc:
        st.error(str(exc))
        return
    st.rerun()


def _pick(row: pd.Series | None, names: tuple[str, ...]) -> object:
    if row is None:
        return None
    for name in names:
        if name in row.index and pd.notna(row[name]):
            return row[name]
    return None


def _render_report(tower_id: str) -> None:
    reports = load_parquet("tower_alert_report")
    rows = reports.loc[reports["tower_id"].eq(tower_id)] if "tower_id" in reports.columns else pd.DataFrame()
    row = None
    if not rows.empty:
        if "as_of_date" in rows.columns:
            rows = rows.sort_values("as_of_date", kind="stable")
        row = rows.iloc[-1]
    else:
        st.info(NO_DATA)
    metrics = (
        ("Weakest signal", ("signal_min", "signal_min_24h", "min_signal_dbm"), "{:,.1f} dBm"),
        ("Average signal", ("signal_avg", "signal_avg_24h", "avg_signal_dbm"), "{:,.1f} dBm"),
        ("Peak load", ("load_max", "max_load", "max_load_24h"), "{:,.2f}"),
        ("Dropped calls", ("dropped_calls", "dropped_calls_24h"), "{:,.0f}"),
        ("Hours down", ("outage_hours", "outage_hours_24h"), "{:,.1f} h"),
        ("Customers affected", ("affected_customers_24h", "affected_customers"), "{:,.0f}"),
    )
    columns = st.columns(len(metrics))
    for column, (label, names, pattern) in zip(columns, metrics):
        value = _pick(row, names)
        column.metric(label, "N/A" if value is None else pattern.format(float(value)), border=True)
    st.caption("Last 24 hours for this tower.")


def _render_impact(tower_id: str) -> None:
    impacts = load_parquet("tower_alert_impact", filters=(("tower_id", "==", tower_id),))
    if impacts.empty:
        st.info("No affected customers are available for this alert.")
        return
    ranked = load_ranked_customers()
    if not ranked.empty and "customer_id" in ranked.columns:
        extra = ranked[[c for c in ("customer_id", "zone", "churn_probability") if c in ranked.columns]]
        impacts = impacts.drop(
            columns=[c for c in ("zone", "churn_probability") if c in impacts.columns]
        ).merge(extra, on="customer_id", how="left")
    impacts = sort_impacted_customers(impacts)

    red = int(impacts["zone"].eq("RED").sum()) if "zone" in impacts.columns else None
    probability = (
        pd.to_numeric(impacts["churn_probability"], errors="coerce").mean()
        if "churn_probability" in impacts.columns else None
    )
    render_kpis(
        {
            "Customers affected": format_count(len(impacts)),
            "In RED zone": "N/A" if red is None else format_count(red),
            "Average churn probability": "N/A" if probability is None or pd.isna(probability)
            else format_percent(probability),
        }
    )
    render_table(
        impacts,
        {
            "customer_id": "Customer",
            "segment": "Segment",
            "zone": "Zone",
            "churn_probability": "Churn probability",
            "dropped_calls_24h": "Dropped calls (24 h)",
        },
        badge_columns=("zone",),
        percent_columns=("churn_probability",),
        count_columns=("dropped_calls_24h",),
        alt="Customers served by this tower, riskiest first",
    )
    st.caption("Riskiest customers first. Open Customer Detail to see one customer's history.")


def _render_panel(alert: pd.Series) -> None:
    st.divider()
    st.subheader(f"Selected alert: {alert['tower_id']}")
    st.markdown(
        f"{alert['city']} / {alert['zone']} · {_badge(alert['severity'])} · "
        f"{_badge(alert['status'])} · Team {alert['team_id']}  \n"
        f"Reason: {alert['reason']}"
    )
    note_col, ack_col, resolve_col = st.columns([4, 1, 1], vertical_alignment="bottom")
    alert_id = str(alert["alert_id"])
    note = note_col.text_input("Note (optional)", key=f"note_{alert_id}", max_chars=4000)
    if ack_col.button("Acknowledge", key=f"ack_{alert_id}", disabled=alert["status"] != "OPEN", width="stretch"):
        _update(alert_id, "ACKNOWLEDGED", note)
    if resolve_col.button(
        "Resolve", key=f"resolve_{alert_id}", disabled=alert["status"] not in ACTIVE_STATUSES,
        type="primary", width="stretch",
    ):
        _update(alert_id, "RESOLVED", note)

    report_tab, impact_tab = st.tabs(["Report (24 hours)", "Customers affected"])
    with report_tab:
        _render_report(str(alert["tower_id"]))
    with impact_tab:
        _render_impact(str(alert["tower_id"]))


# ------------------------------------------------------------------ tabs
def _render_todo(alerts: pd.DataFrame) -> None:
    todo = alerts.loc[alerts["status"].isin(ACTIVE_STATUSES)]
    if todo.empty:
        st.success("Nothing to handle right now.")
        return
    status = choice_control("Show", ["All", "OPEN", "ACKNOWLEDGED"], "alert_status_filter")
    if status != "All":
        todo = todo.loc[todo["status"].eq(status)]
    todo = _sorted(todo)
    if todo.empty:
        st.info("No alerts with this status.")
        return

    st.caption("Click a row to open its report and take action.")
    tabs = st.tabs(
        [f"{name.title()} ({int(todo['severity'].eq(name).sum()):,})" for name in SEVERITIES]
    )
    for tab, name in zip(tabs, SEVERITIES):
        with tab:
            part = todo.loc[todo["severity"].eq(name)]
            if part.empty:
                st.caption(f"No {name.lower()} alerts.")
            else:
                _selectable_table(part.reset_index(drop=True), f"alerts_{name.lower()}")

    ids = todo["alert_id"].astype(str).tolist()
    selected = st.session_state.get("selected_alert_id")
    if selected not in ids:
        selected = ids[0]
    _render_panel(todo.loc[todo["alert_id"].astype(str).eq(selected)].iloc[0])


def _render_history(alerts: pd.DataFrame) -> None:
    done = alerts.loc[alerts["status"].eq("RESOLVED")]
    if done.empty:
        st.info("No resolved alerts yet.")
        return
    severity = choice_control("Severity", ["All", *SEVERITIES], "alert_history_filter")
    if severity != "All":
        done = done.loc[done["severity"].eq(severity)]
    labels = {
        "tower_id": "Tower",
        "city": "City",
        "severity": "Severity",
        "reason": "Reason",
        "team_id": "Team",
        "acknowledged_by": "Acknowledged by",
        "acknowledged_at": "Acknowledged at",
        "resolved_at": "Resolved at",
    }
    render_table(
        _sorted(done),
        {column: name for column, name in labels.items() if column in done.columns},
        badge_columns=("severity",),
        datetime_columns=("acknowledged_at", "resolved_at"),
        alt="Resolved alerts with who handled them",
    )


def _render_alerts() -> None:
    alerts = _load_alerts()
    if alerts is None:
        return
    if alerts.empty:
        st.info("No alerts for your team right now. New alerts appear here automatically.")
        return

    render_kpis(alert_kpi_values(alerts))
    st.caption(f"Last updated {datetime.now().astimezone():%H:%M:%S}. Refreshes every 30 seconds.")

    active = int(alerts["status"].isin(ACTIVE_STATUSES).sum())
    resolved = int(alerts["status"].eq("RESOLVED").sum())
    todo_tab, history_tab = st.tabs([f"To handle ({active:,})", f"History ({resolved:,})"])
    with todo_tab:
        _render_todo(alerts)
    with history_tab:
        _render_history(alerts)


def render() -> None:
    is_management = st.session_state.get("role") == "management"
    st.title("Tower alerts" if is_management else "My alerts", icon=":material/notifications_active:")
    st.caption(
        "Open: nobody has picked it up. Acknowledged: a team is working on it. "
        "Resolved: fixed."
    )
    fragment = getattr(st, "fragment", None)
    if fragment is None:
        _render_alerts()
        return
    fragment(run_every="30s")(_render_alerts)()