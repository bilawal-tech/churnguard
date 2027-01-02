from __future__ import annotations

import logging
from typing import Any

import httpx
import streamlit as st

from ui.settings import API_BASE_URL

logger = logging.getLogger("churnguard.ui")

CONNECT_TIMEOUT = 3.0
READ_TIMEOUT = 10.0


class APIError(Exception):
    """An API failure with a concise, user-facing message."""

    def __init__(self, message: str, status_code: int | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code


@st.cache_resource
def _client() -> httpx.Client:
    """Ek hi connection dobara istemal hota hai (har call par nayi nahi banti)."""
    return httpx.Client(
        base_url=API_BASE_URL,
        timeout=httpx.Timeout(READ_TIMEOUT, connect=CONNECT_TIMEOUT),
    )


def _session_token() -> str:
    token = st.session_state.get("token")
    if not token:
        raise APIError("Please sign in to continue.")
    return str(token)


def _clear_session() -> None:
    st.session_state.clear()


def _error_message(response: httpx.Response) -> str:
    try:
        payload = response.json()
    except ValueError:
        return f"API request failed (HTTP {response.status_code})."

    detail: Any = payload.get("detail") if isinstance(payload, dict) else None
    if isinstance(detail, list):
        messages = [
            str(item.get("msg", "Invalid request"))
            for item in detail
            if isinstance(item, dict)
        ]
        detail = "; ".join(messages)
    if isinstance(detail, str) and detail.strip():
        return detail
    return f"API request failed (HTTP {response.status_code})."


def _request(
    method: str,
    path: str,
    *,
    payload: dict[str, Any] | None = None,
    authenticated: bool = True,
) -> Any:
    headers = {"Authorization": f"Bearer {_session_token()}"} if authenticated else {}
    try:
        response = _client().request(method, path, json=payload, headers=headers)
    except httpx.ConnectError as exc:
        logger.exception("Could not connect to ChurnGuard API at %s", API_BASE_URL)
        raise APIError(
            "Cannot reach the ChurnGuard server. Please try again in a moment."
        ) from exc
    except httpx.RequestError as exc:
        logger.exception("ChurnGuard API request to %s failed", API_BASE_URL)
        raise APIError(
            "The ChurnGuard server did not answer in time."
        ) from exc

    if response.status_code == 401 and authenticated:
        _clear_session()
        st.rerun()
    if not response.is_success:
        raise APIError(_error_message(response), response.status_code)
    if response.status_code == 204:
        return None
    try:
        return response.json()
    except ValueError as exc:
        raise APIError("The API returned an invalid response.") from exc


def login(team_id: str, password: str) -> dict[str, Any]:
    return _request(
        "POST",
        "/api/auth/login",
        payload={"team_id": team_id, "password": password},
        authenticated=False,
    )


def signup(
    name: str,
    team_id: str,
    password: str,
    invite_code: str | None = None,
) -> dict[str, Any]:
    return _request(
        "POST",
        "/api/auth/signup",
        payload={
            "name": name,
            "team_id": team_id,
            "password": password,
            "invite_code": invite_code or None,
        },
        authenticated=False,
    )


def signup_enabled() -> bool:
    result = _request("GET", "/api/auth/config", authenticated=False)
    if not isinstance(result, dict) or type(result.get("signup_enabled")) is not bool:
        raise APIError("The API returned an invalid auth config response.")
    return result["signup_enabled"]


def me() -> dict[str, Any]:
    return _request("GET", "/api/auth/me")


def get_alerts() -> list[dict[str, Any]]:
    result = _request("GET", "/api/tower/alerts")
    if not isinstance(result, list):
        raise APIError("The API returned an invalid alerts response.")
    return result


def update_alert_status(
    alert_id: str,
    status: str,
    note: str | None = None,
) -> dict[str, Any]:
    return _request(
        "PATCH",
        f"/api/tower/alerts/{alert_id}/status",
        payload={"status": status, "note": note or None},
    )