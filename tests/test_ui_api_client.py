import importlib

import httpx
import pytest

from ui import api_client, settings


@pytest.mark.parametrize(
    ("error", "expected_message"),
    [
        (
            httpx.ConnectError("connection refused", request=httpx.Request("GET", "/")),
            "Cannot reach the ChurnGuard server. Please try again in a moment.",
        ),
        (
            httpx.ReadTimeout("read timed out", request=httpx.Request("GET", "/")),
            "The ChurnGuard server did not answer in time.",
        ),
    ],
)
def test_request_errors_hide_api_details(monkeypatch, caplog, error, expected_message):
    class FailedRequest:
        def request(self, *args, **kwargs):
            raise error

    monkeypatch.setattr(api_client, "_client", lambda: FailedRequest())

    with pytest.raises(api_client.APIError) as raised:
        api_client._request("GET", "/health", authenticated=False)

    assert str(raised.value) == expected_message
    assert "127.0.0.1" not in str(raised.value)
    assert "uvicorn" not in str(raised.value)
    assert "churnguard.ui" in caplog.text
    assert "127.0.0.1:8000" in caplog.text
    assert type(error).__name__ in caplog.text


def test_api_base_url_uses_environment_override(monkeypatch):
    original = settings.API_BASE_URL
    monkeypatch.setattr(settings, "API_BASE_URL", original)
    monkeypatch.setenv("API_BASE_URL", "https://api.example.invalid/")

    importlib.reload(settings)

    assert settings.API_BASE_URL == "https://api.example.invalid"
