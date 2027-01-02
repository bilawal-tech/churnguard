from __future__ import annotations

import sys
import time
from pathlib import Path
from typing import Any

import streamlit as st

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from ui import api_client
from ui.data import data_as_of_caption
from ui.settings import (
    API_BASE_URL,
    DARK_BORDER,
    DARK_POPUP,
    LIGHT_BORDER,
    LIGHT_POPUP,
)
from ui.views import (
    alerts,
    churn,
    customer_detail,
    customers,
    offers,
    overview,
    teams,
    tower_detail,
    towers,
)

VERIFY_EVERY_SECONDS = 300  # token ko backend se 5 minute mein ek baar check karo
SESSION_KEYS = ("token", "team_id", "role", "name", "verified_at")

logged_out = not st.session_state.get("token")
st.set_page_config(
    page_title="ChurnGuard",
    page_icon=":material/cell_tower:",
    layout="wide",
    initial_sidebar_state="collapsed" if logged_out else "auto",
)
if st.context.theme.type == "dark":
    popup_background = DARK_POPUP
    popup_border = DARK_BORDER
else:
    popup_background = LIGHT_POPUP
    popup_border = LIGHT_BORDER

hidden_sidebar_css = (
    """
    [data-testid="stSidebar"],
    [data-testid="stSidebarCollapseButton"],
    [data-testid="stExpandSidebarButton"],
    [data-testid="stSidebarNav"] {
        display: none !important;
    }
    """
    if logged_out
    else ""
)

st.markdown(
    f"""
    <style>
    {hidden_sidebar_css}
    .stMainBlockContainer {{ padding-top: 1.5rem; }}
    [data-testid="stMetric"] {{
        box-sizing: border-box;
        min-height: 7.25rem;
        border-radius: 0.75rem;
        padding: 0.75rem 1rem;
        background-color: var(--secondary-background-color);
    }}
    [data-testid="stMetricLabel"] [data-testid="stMarkdownContainer"],
    [data-testid="stMetricLabel"] [data-testid="stMarkdownContainer"] p,
    [data-testid="stMetricValue"] [data-testid="stMarkdownContainer"],
    [data-testid="stMetricValue"] [data-testid="stMarkdownContainer"] p {{
        white-space: normal;
        text-overflow: clip;
        overflow-wrap: anywhere;
        overflow: visible;
        line-height: 1.2;
    }}
    [data-testid="stMetricValue"] {{
        font-size: clamp(1.25rem, 2.2vw, 2rem);
    }}
    [data-testid="stPlotlyChart"],
    [data-testid="stDataFrame"],
    [data-testid="stForm"] {{
        box-sizing: border-box;
        background-color: var(--secondary-background-color);
        border: 1px solid var(--border-color);
        border-radius: 0.75rem;
        padding: 0.75rem;
    }}
    [data-baseweb="popover"],
    [data-testid="stPopoverBody"],
    [data-testid="stDialog"],
    [role="dialog"] {{
        background-color: {popup_background};
        border: 1px solid {popup_border};
    }}
    [data-baseweb="menu"],
    [role="listbox"] {{
        background-color: {popup_background};
    }}
    </style>
    """,
    unsafe_allow_html=True,
)

for key in SESSION_KEYS:
    st.session_state.setdefault(key, None)


# ---------------------------------------------------------------- login
def _accept_auth(response: dict[str, Any]) -> None:
    user = response["user"]
    st.session_state["token"] = response["access_token"]
    st.session_state["team_id"] = user["team_id"]
    st.session_state["role"] = user["role"]
    st.session_state["name"] = user["name"]
    st.session_state["verified_at"] = time.monotonic()
    st.rerun()


def _login_view() -> None:
    st.title("ChurnGuard", icon=":material/cell_tower:")
    st.caption(f"Telecom churn and tower early-warning dashboard · API {API_BASE_URL}")
    try:
        show_signup = api_client.signup_enabled()
    except api_client.APIError:
        show_signup = False

    tabs = st.tabs(["Login", "Sign up"] if show_signup else ["Login"])

    with tabs[0]:
        with st.form("login_form"):
            team_id = st.text_input("Team ID", max_chars=32)
            password = st.text_input("Password", type="password")
            submitted = st.form_submit_button("Login", type="primary")
        if submitted:
            try:
                _accept_auth(api_client.login(team_id.strip().upper(), password))
            except api_client.APIError as exc:
                st.error(str(exc))

    if show_signup:
        with tabs[1]:
            team_id = st.text_input("Team ID", max_chars=32, key="signup_team_id")
            with st.form("signup_form"):
                name = st.text_input("Name", max_chars=120)
                password = st.text_input("Password", type="password", key="signup_password")
                invite_code = st.text_input("Invite code", type="password")
                submitted = st.form_submit_button("Create account", type="primary")
            if submitted:
                try:
                    _accept_auth(
                        api_client.signup(name, team_id.strip().upper(), password, invite_code)
                    )
                except api_client.APIError as exc:
                    st.error(str(exc))


def _sidebar() -> None:
    with st.sidebar:
        st.title("ChurnGuard")
        st.caption(f"Team {st.session_state['team_id']}")
        st.caption(f"Role · {str(st.session_state['role']).upper()}")
        st.caption(st.session_state["name"])
        freshness_caption = data_as_of_caption()
        if freshness_caption is not None:
            st.caption(freshness_caption)
        if st.button("Logout", icon=":material/logout:", width="stretch"):
            api_client._clear_session()
            st.rerun()


# ----------------------------------------------------------- navigation
# title -> (icon, render function, ek line ki wazahat)
PAGES: dict[str, tuple[str, Any, str]] = {
    "Overview": (
        ":material/dashboard:", overview.render,
        "One-screen summary of customers, towers, alerts and teams.",
    ),
    "Alerts": (
        ":material/notifications_active:", alerts.render,
        "All tower alerts from every team, with their current status.",
    ),
    "My Alerts": (
        ":material/notifications_active:", alerts.render,
        "Tower alerts assigned to your team. Acknowledge and resolve them here.",
    ),
    "Towers": (
        ":material/cell_tower:", towers.render,
        "Status and performance of all 110 towers. Pick one to open its detail.",
    ),
    "Tower Detail": (
        ":material/analytics:", tower_detail.render,
        "One tower: customers served, 30-day load and signal, alert history.",
    ),
    "Customers": (
        ":material/groups:", customers.render,
        "Customer counts by city and risk zone, and who churned or returned.",
    ),
    "Customer Detail": (
        ":material/person_search:", customer_detail.render,
        "One customer: profile, 30-day activity, serving towers and offers.",
    ),
    "Churn": (
        ":material/monitoring:", churn.render,
        "How well the churn model works and which customers are most at risk.",
    ),
    "Offers": (
        ":material/local_offer:", offers.render,
        "Did offers change recharge, spend or churn? Treatment versus control.",
    ),
    "Teams": (
        ":material/groups_2:", teams.render,
        "How each field team is handling its alerts.",
    ),
}

# role -> section -> pages
LAYOUT: dict[str, dict[str, list[str]]] = {
    "management": {
        "Overview": ["Overview"],
        "Towers": ["Alerts", "Towers", "Tower Detail"],
        "Customers": ["Customers", "Customer Detail"],
        "Churn": ["Churn"],
        "Offers": ["Offers"],
        "Teams": ["Teams"],
    },
    "retention": {
        "Customers": ["Customers", "Customer Detail"],
        "Churn": ["Churn"],
        "Offers": ["Offers"],
        "Towers": ["Towers", "Tower Detail"],
    },
    "field": {
        "Towers": ["My Alerts", "Towers", "Tower Detail"],
    },
}


def _navigation() -> None:
    role = st.session_state["role"]
    layout = LAYOUT.get(role)
    if layout is None:
        st.error(f"Unknown role: {role}")
        st.stop()

    pages: dict[str, list[Any]] = {}
    by_title: dict[str, Any] = {}
    for section, titles in layout.items():
        pages[section] = []
        for title in titles:
            icon, renderer, help_text = PAGES[title]
            page = st.Page(
                renderer,
                title=title,
                icon=icon,
                url_path=title.lower().replace(" ", "-"),
                help=help_text,
            )
            pages[section].append(page)
            by_title[title] = page

    # views in pages se ek dusre par jaane ke liye
    st.session_state["navigation_mode"] = "pages"
    st.session_state["tower_detail_page"] = by_title["Tower Detail"]
    if "Customer Detail" in by_title:
        st.session_state["customer_detail_page"] = by_title["Customer Detail"]

    st.navigation(pages, position="sidebar").run()


# ------------------------------------------------------------------ run
if logged_out:
    st.navigation(
        [
            st.Page(
                _login_view,
                title="Login",
                url_path="",
                default=True,
            )
        ],
        position="hidden",
    ).run()
    st.stop()

# Token ko har click par backend se verify nahi karte (slow tha): 5 minute mein ek baar.
verified_at = st.session_state["verified_at"]
if verified_at is None or time.monotonic() - verified_at > VERIFY_EVERY_SECONDS:
    try:
        user = api_client.me()
    except api_client.APIError as exc:
        st.error(str(exc))
        st.stop()
    st.session_state["team_id"] = user["team_id"]
    st.session_state["role"] = user["role"]
    st.session_state["name"] = user["name"]
    st.session_state["verified_at"] = time.monotonic()

_sidebar()
_navigation()