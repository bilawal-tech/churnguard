import importlib
from pathlib import Path

import pandas as pd
import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest


APP_PATH = Path(__file__).resolve().parents[1] / "ui" / "app.py"

PAGE_NAMES = (
    "customers",
    "churn",
    "offers",
    "overview",
    "towers",
    "tower_detail",
    "customer_detail",
    "teams",
    "alerts",
)

PAGE_CAPTIONS = {
    "customers": "Customer counts, risk zones and churn activity by city.",
    "churn": "Churn model performance and customers at risk.",
    "towers": "Status and performance across the tower network.",
    "teams": "Field-team alert workload and activity.",
}

METRIC_MARKDOWN_SELECTORS = (
    '[data-testid="stMetricLabel"] [data-testid="stMarkdownContainer"]',
    '[data-testid="stMetricValue"] [data-testid="stMarkdownContainer"]',
)


def _render_fixtures():
    ranked = pd.DataFrame(
        [
            {
                "customer_id": "C1",
                "city": "Karachi",
                "zone": "RED",
                "churn_probability": 0.8,
                "current_status": "ACTIVE",
                "score_as_of": "2026-09-27",
                "segment": "Value",
                "arpu_band": "High",
                "device_type": "4G",
                "signup_date": "2025-01-01",
            }
        ]
    )
    alert_rows = pd.DataFrame(
        [
            {
                "alert_id": "A1",
                "tower_id": "T1",
                "team_id": "FT0101",
                "city": "Karachi",
                "zone": "South",
                "severity": "HIGH",
                "reason": "Weak signal",
                "source": "Rule",
                "status": "OPEN",
                "affected_customers_24h": 1,
            }
        ]
    )
    frames = {
        "customer_journey": pd.DataFrame(
            [
                {
                    "customer_id": "C1",
                    "is_reactivated": False,
                    "times_suspended": 0,
                    "times_reactivated": 0,
                    "churned_date": None,
                }
            ]
        ),
        "customer_city_summary": pd.DataFrame(
            [
                {
                    "city": "Karachi",
                    "customers": 1,
                    "active": 1,
                    "suspended": 0,
                    "churned": 0,
                    "reactivated": 0,
                    "churn_rate": 0.0,
                }
            ]
        ),
        "customer_overview": ranked[
            ["customer_id", "current_status", "city"]
        ].copy(),
        "churn_scores": pd.DataFrame([{"score_as_of": "2026-09-27"}]),
        "tower_status": pd.DataFrame(
            [
                {
                    "tower_id": "T1",
                    "status": "WORKING",
                    "city": "Karachi",
                    "zone": "South",
                    "active_users": 10,
                    "team_id": "FT0101",
                    "uptime_pct": 99.0,
                    "as_of_date": "2026-09-27",
                }
            ]
        ),
        "tower_profile": pd.DataFrame(
            [
                {
                    "tower_id": "T1",
                    "capacity_users": 100,
                    "home_customers": 1,
                    "served_customers_30d": 1,
                    "roaming_in_30d": 0,
                    "utilization": 0.1,
                    "avg_active_users_night": 1,
                    "avg_active_users_morning": 2,
                    "avg_active_users_afternoon": 3,
                    "avg_active_users_evening": 4,
                }
            ]
        ),
        "tower_performance": pd.DataFrame(
            [
                {
                    "tower_id": "T1",
                    "performance_score": 90.0,
                    "rank": 1,
                    "tier": "Best",
                    "outage_count": 0,
                    "alert_count": 1,
                }
            ]
        ),
        "tower_profile_daily": pd.DataFrame(
            [
                {
                    "tower_id": "T1",
                    "event_date": "2026-09-27",
                    "active_users": 10,
                    "avg_signal": -80,
                    "dropped_calls": 0,
                    "outage_hours": 0,
                }
            ]
        ),
        "tower_alerts_history": pd.DataFrame(
            columns=["tower_id", "event_date", "severity", "reason", "team_id"]
        ),
        "tower_alerts_combined": pd.DataFrame(
            [
                {
                    "tower_id": "T1",
                    "risk_score_b": 0.1,
                    "city": "Karachi",
                    "zone": "South",
                    "final_severity": "LOW",
                    "source": "Model",
                    "team_id": "FT0101",
                }
            ]
        ),
        "tower_alert_report": pd.DataFrame(
            [
                {
                    "tower_id": "T1",
                    "signal_min": -90,
                    "signal_avg": -80,
                    "load_max": 0.5,
                    "dropped_calls": 1,
                    "outage_hours": 0,
                    "affected_customers_24h": 1,
                }
            ]
        ),
        "tower_alert_impact": pd.DataFrame(
            [
                {
                    "customer_id": "C1",
                    "segment": "Value",
                    "dropped_calls_24h": 1,
                }
            ]
        ),
        "customer_daily_30d": pd.DataFrame(
            [
                {
                    "customer_id": "C1",
                    "event_date": "2026-09-27",
                    "data_mb": 10,
                    "spend": 100,
                    "recharge_amount": 100,
                    "dropped_calls": 0,
                }
            ]
        ),
        "customer_tower_serving": pd.DataFrame(
            [
                {
                    "customer_id": "C1",
                    "tower_id": "T1",
                    "share": 1.0,
                    "bands_served_30d": 10,
                }
            ]
        ),
        "customer_offers": pd.DataFrame(
            [
                {
                    "customer_id": "C1",
                    "offer_type": "Welcome",
                    "group": "treatment",
                    "sent_date": "2026-09-01",
                    "final_action": "accepted",
                }
            ]
        ),
        "offers_summary": pd.DataFrame(
            [{"offer_type": "Welcome", "n_treatment": 10, "n_control": 10}]
        ),
        "group_churn": pd.DataFrame(
            [{"offer_group": "treatment", "customers": 10, "churned": 1}]
        ),
    }
    return ranked, alert_rows, frames


def _patch_page(monkeypatch, page_name, ranked, alert_rows, frames):
    page = importlib.import_module(f"ui.views.{page_name}")

    def load_parquet(table_name, data_dir=None, *, columns=None, filters=None):
        frame = frames.get(table_name, pd.DataFrame()).copy()
        for column, operator, value in filters or ():
            if operator == "==" and column in frame.columns:
                frame = frame.loc[frame[column].eq(value)]
        if columns is not None:
            frame = frame.reindex(columns=list(columns))
        return frame.reset_index(drop=True)

    if hasattr(page, "load_parquet"):
        monkeypatch.setattr(page, "load_parquet", load_parquet)
    if hasattr(page, "load_ranked_customers"):
        monkeypatch.setattr(page, "load_ranked_customers", lambda: ranked.copy())
    if hasattr(page, "load_customer_rows"):
        monkeypatch.setattr(
            page,
            "load_customer_rows",
            lambda table_name, customer_id: frames.get(
                table_name, pd.DataFrame()
            ).copy(),
        )
    if hasattr(page, "load_csv"):
        monkeypatch.setattr(
            page,
            "load_csv",
            lambda filename: pd.DataFrame(
                [{"feature": "usage", "importance": 0.5}]
            ),
        )
    if hasattr(page, "_alerts"):
        monkeypatch.setattr(page, "_alerts", lambda: alert_rows.copy())
    if hasattr(page, "team_summary"):
        monkeypatch.setattr(
            page,
            "team_summary",
            lambda teams, towers, alerts: pd.DataFrame(
                [
                    {
                        "team_id": "FT0101",
                        "open": 1,
                        "acknowledged": 0,
                        "resolved": 0,
                        "assigned_towers": 1,
                        "last_update": pd.Timestamp("2026-09-27"),
                        "acknowledged_by": "N/A",
                    }
                ]
            ),
        )
    if page_name == "alerts":
        monkeypatch.setattr(page, "_load_alerts", lambda: alert_rows.copy())
        monkeypatch.setattr(
            page.st, "fragment", lambda **kwargs: lambda function: function
        )
    if page_name == "towers":
        monkeypatch.setattr(
            page,
            "_load_tower_table",
            lambda: pd.DataFrame(
                [
                    {
                        **frames["tower_status"].iloc[0].to_dict(),
                        "performance_score": 90.0,
                        "rank": 1,
                        "tier": "Best",
                        "outage_count": 0,
                        "alert_count": 1,
                    }
                ]
            ),
        )
    if page_name == "churn":
        monkeypatch.setattr(
            page,
            "load_json",
            lambda filename: {
                "selected_model": "baseline",
                "models": {
                    "baseline": {
                        "roc_auc": 0.8,
                        "pr_auc": 0.5,
                        "top_10_percent": {"precision": 0.6, "recall": 0.3},
                    }
                },
                "class_counts": {"all": {"0": 8, "1": 2}},
                "confusion_matrix": [[7, 1], [1, 1]],
                "scoring_customer_count": 1,
            },
        )
    if page_name == "offers":
        offer_row = {
            "offer_type": "Welcome",
            "acceptance_rate": 0.5,
        }
        for _, key, _, _, _ in page.OUTCOMES:
            offer_row[f"uplift_{key}"] = 0.1
            offer_row[f"ci_{key}_low"] = -0.1
            offer_row[f"ci_{key}_high"] = 0.2
        monkeypatch.setattr(
            page,
            "load_json",
            lambda filename: {
                "eligible_offer_count": 1,
                "overall": {
                    "acceptance_rate": 0.5,
                    "n_treatment": 10,
                    "n_control": 10,
                },
            },
        )
        monkeypatch.setattr(
            page,
            "offers_uplift_table",
            lambda analysis, summary: pd.DataFrame([offer_row]),
        )


def test_render_kpis_limits_rows_to_three(monkeypatch):
    from ui.views._components import render_kpis

    row_sizes = []

    class MetricColumn:
        def metric(self, label, value, *, border):
            return None

    def capture_columns(count):
        row_sizes.append(count)
        return [MetricColumn() for _ in range(count)]

    monkeypatch.setattr(st, "columns", capture_columns)

    render_kpis({f"Metric {index}": str(index) for index in range(7)})
    assert row_sizes == [3, 3, 1]

    row_sizes.clear()
    render_kpis({"First": "1", "Second": "2"})
    assert row_sizes == [2]


@pytest.mark.parametrize("page_name", PAGE_NAMES)
def test_page_render_has_no_exceptions(monkeypatch, page_name):
    ranked, alert_rows, frames = _render_fixtures()
    _patch_page(monkeypatch, page_name, ranked, alert_rows, frames)

    app = AppTest.from_string(
        f"""
import streamlit as st
st.session_state["role"] = "management"
st.session_state["team_id"] = "FT0101"
st.session_state["selected_customer_id"] = "C1"
st.session_state["selected_tower_id"] = "T1"
from ui.views.{page_name} import render
render()
"""
    ).run()

    assert not app.exception
    if page_name in PAGE_CAPTIONS:
        assert app.caption[0].value == PAGE_CAPTIONS[page_name]
    if page_name == "customers":
        assert any("2026-09-27" in element.value for element in app.markdown)
        assert any("NOT_SCORED" in element.value for element in app.markdown)
        assert any(
            "Zones rank scored active customers by churn probability" in element.value
            for element in app.markdown
        )
        assert not any(
            "Right now RED starts at about" in element.value
            for element in [*app.markdown, *app.caption]
        )
    if page_name == "customer_detail":
        assert sum(
            "Zone is based on rank among active customers, not a fixed probability."
            in element.value
            for element in app.caption
        ) == 1


def test_logged_out_app_registers_only_hidden_login_page(monkeypatch):
    from ui import api_client

    monkeypatch.setattr(api_client, "signup_enabled", lambda: False)
    original_navigation = st.navigation
    original_markdown = st.markdown
    original_set_page_config = st.set_page_config
    navigation_calls = []
    markdown_calls = []
    page_config_calls = []
    tab_calls = []
    original_tabs = st.tabs

    def capture_markdown(body, *args, **kwargs):
        markdown_calls.append(str(body))
        return original_markdown(body, *args, **kwargs)

    def capture_page_config(*args, **kwargs):
        page_config_calls.append(kwargs.copy())
        return original_set_page_config(*args, **kwargs)

    def capture_tabs(labels):
        tab_calls.append(list(labels))
        return original_tabs(labels)

    def capture_navigation(pages, *, position="sidebar", **kwargs):
        navigation_calls.append((position, list(pages)))
        return original_navigation(pages, position=position, **kwargs)

    monkeypatch.setattr(st, "navigation", capture_navigation)
    monkeypatch.setattr(st, "markdown", capture_markdown)
    monkeypatch.setattr(st, "set_page_config", capture_page_config)
    monkeypatch.setattr(st, "tabs", capture_tabs)

    app = AppTest.from_file(str(APP_PATH))
    app.context = {"theme": "light"}
    app.run()

    assert not app.exception
    assert len(navigation_calls) == 1
    position, pages = navigation_calls[0]
    assert position == "hidden"
    assert [page.title for page in pages] == ["Login"]
    assert pages[0].url_path == ""
    assert app.title[0].value == "ChurnGuard"
    assert app.caption[0].value == "Telecom churn and tower early-warning dashboard"
    assert "127.0.0.1" not in app.caption[0].value
    assert tab_calls == [["Login"]]
    assert page_config_calls[0]["initial_sidebar_state"] == "collapsed"
    assert all(
        f'[data-testid="{test_id}"]' in markdown_calls[0]
        for test_id in (
            "stSidebar",
            "stSidebarCollapseButton",
            "stExpandSidebarButton",
            "stSidebarNav",
        )
    )
    for selector in METRIC_MARKDOWN_SELECTORS:
        assert selector in markdown_calls[0]
    assert "white-space: normal;" in markdown_calls[0]
    assert "text-overflow: clip;" in markdown_calls[0]
    assert "overflow-wrap: anywhere;" in markdown_calls[0]
    assert "text-overflow: ellipsis" not in markdown_calls[0]
    assert "white-space: nowrap" not in markdown_calls[0]


def test_logout_clears_auth_navigation_and_widget_state(monkeypatch):
    from ui import data
    from ui import api_client

    monkeypatch.setattr(data, "data_as_of_caption", lambda: None)
    monkeypatch.setattr(api_client, "signup_enabled", lambda: True)
    original_navigation = st.navigation

    class NavigationStub:
        def run(self):
            return None

    def skip_protected_pages(pages, *, position="sidebar", **kwargs):
        if position == "hidden":
            return original_navigation(pages, position=position, **kwargs)
        return NavigationStub()

    monkeypatch.setattr(st, "navigation", skip_protected_pages)

    app = AppTest.from_file(str(APP_PATH))
    app.context = {"theme": "light"}
    app.session_state["token"] = "test-token"
    app.session_state["team_id"] = "MG0001"
    app.session_state["role"] = "management"
    app.session_state["name"] = "Test"
    app.session_state["verified_at"] = 10**10
    app.session_state["signup_team_id"] = "stale-team"
    app.session_state["widget_probe"] = "stale-widget"
    app.run()
    assert not app.exception

    app.button[0].click().run()

    assert not app.exception
    for key in ("token", "team_id", "role", "name", "verified_at"):
        assert app.session_state.get(key) is None
    for key in ("navigation_mode", "tower_detail_page", "customer_detail_page"):
        assert key not in app.session_state
    assert "widget_probe" not in app.session_state
    assert app.session_state["signup_team_id"] == ""


def test_retention_navigation_does_not_register_teams(monkeypatch):
    from ui import data

    monkeypatch.setattr(data, "data_as_of_caption", lambda: None)
    original_markdown = st.markdown
    original_set_page_config = st.set_page_config
    registered_pages = []
    markdown_calls = []
    page_config_calls = []

    def capture_markdown(body, *args, **kwargs):
        markdown_calls.append(str(body))
        return original_markdown(body, *args, **kwargs)

    def capture_page_config(*args, **kwargs):
        page_config_calls.append(kwargs.copy())
        return original_set_page_config(*args, **kwargs)

    class NavigationStub:
        def run(self):
            return None

    def capture_navigation(pages, *, position="sidebar", **kwargs):
        registered_pages.extend(
            page
            for section_pages in pages.values()
            for page in section_pages
        )
        return NavigationStub()

    monkeypatch.setattr(st, "navigation", capture_navigation)
    monkeypatch.setattr(st, "markdown", capture_markdown)
    monkeypatch.setattr(st, "set_page_config", capture_page_config)

    app = AppTest.from_file(str(APP_PATH))
    app.context = {"theme": "light"}
    app.session_state["token"] = "test-token"
    app.session_state["team_id"] = "RT0001"
    app.session_state["role"] = "retention"
    app.session_state["name"] = "Test"
    app.session_state["verified_at"] = 10**10
    app.run()

    assert not app.exception
    assert "Teams" not in {page.title for page in registered_pages}
    assert page_config_calls[0]["initial_sidebar_state"] == "auto"
    assert all(
        f'[data-testid="{test_id}"]' not in markdown_calls[0]
        for test_id in (
            "stSidebar",
            "stSidebarCollapseButton",
            "stExpandSidebarButton",
            "stSidebarNav",
        )
    )
