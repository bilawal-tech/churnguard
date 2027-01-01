from __future__ import annotations

import os

os.environ.setdefault("JWT_SECRET", "test-import-only-secret-long-enough-for-32-bytes")

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from fastapi.testclient import TestClient
from pydantic import SecretStr
from sqlalchemy import select

from backend.main import create_app
from backend.models import AlertAudit
from backend.settings import Settings


@pytest.fixture
def client(tmp_path):
    ui_dir = tmp_path / "ui"
    silver_dir = tmp_path / "silver"
    field_team_dir = silver_dir / "dim_field_team"
    ui_dir.mkdir()
    field_team_dir.mkdir(parents=True)

    pq.write_table(
        pa.Table.from_pylist(
            [
                {"team_id": "FT0101"},
                {"team_id": "FT0202"},
            ]
        ),
        field_team_dir / "part-0.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "tower_id": "T-A",
                    "as_of_date": "2026-07-28",
                    "status": "ACTIVE",
                    "health": "GOOD",
                    "team_id": "FT0101",
                    "city": "North",
                    "zone": "GREEN",
                },
                {
                    "tower_id": "T-B",
                    "as_of_date": "2026-07-28",
                    "status": "ACTIVE",
                    "health": "GOOD",
                    "team_id": "FT0202",
                    "city": "South",
                    "zone": "AMBER",
                },
                {
                    "tower_id": "T-C",
                    "as_of_date": "2026-07-28",
                    "status": "ACTIVE",
                    "health": "GOOD",
                    "team_id": "FT0101",
                    "city": "North",
                    "zone": "GREEN",
                },
            ]
        ),
        ui_dir / "tower_status.parquet",
    )
    pq.write_table(
        pa.Table.from_pylist(
            [
                {
                    "tower_id": "T-A",
                    "final_severity": "HIGH",
                    "source": "combined",
                    "team_id": "FT0101",
                },
                {
                    "tower_id": "T-B",
                    "final_severity": "MEDIUM",
                    "source": "combined",
                    "team_id": "FT0202",
                },
                {
                    "tower_id": "T-C",
                    "final_severity": "MEDIUM",
                    "source": "ml",
                    "team_id": None,
                },
            ]
        ),
        ui_dir / "tower_alerts_combined.parquet",
    )

    settings = Settings(
        _env_file=None,
        DATABASE_URL="sqlite://",
        JWT_SECRET="test-secret-for-signing-long-enough-for-32-bytes",
        INVITE_CODE_FT="field-code",
        INVITE_CODE_RT="retention-code",
        INVITE_CODE_MG="management-code",
        UI_DATA_DIR=ui_dir,
        SILVER_DIR=silver_dir,
    )
    app = create_app(settings=settings)
    with TestClient(app) as test_client:
        yield test_client


def _signup(
    client: TestClient,
    team_id: str,
    password: str = "Strongpass1",
    invite_code: str | None = "field-code",
):
    return client.post(
        "/api/auth/signup",
        json={
            "team_id": team_id,
            "name": f"User {team_id}",
            "password": password,
            "invite_code": invite_code,
        },
    )


def _token(client: TestClient, team_id: str) -> str:
    response = client.post(
        "/api/auth/login",
        json={"team_id": team_id, "password": "Strongpass1"},
    )
    assert response.status_code == 200
    return response.json()["access_token"]


def test_jwt_secret_requires_at_least_32_bytes():
    from pydantic import ValidationError

    with pytest.raises(
        ValidationError, match="JWT_SECRET must be at least 32 UTF-8 bytes"
    ):
        Settings(_env_file=None, JWT_SECRET="x" * 31)

    Settings(_env_file=None, JWT_SECRET="x" * 32)
    with pytest.raises(
        ValidationError, match="JWT_SECRET must be at least 32 UTF-8 bytes"
    ):
        Settings(_env_file=None, JWT_SECRET="é" * 15)
    Settings(_env_file=None, JWT_SECRET="é" * 16)


def test_signup_valid_invalid_duplicate_and_weak_password(client: TestClient):
    valid = _signup(client, "FT0101")
    assert valid.status_code == 201
    assert valid.json()["user"]["role"] == "field"
    assert "password_hash" not in valid.json()

    assert _signup(client, "FT9999").status_code == 400
    assert _signup(client, "FT0101").status_code == 409
    assert _signup(client, "FT0202", password="allletters").status_code == 400


def test_field_signup_requires_invite_code_before_team_lookup(client: TestClient):
    assert _signup(client, "FT0101", invite_code=None).status_code == 403
    assert _signup(client, "FT0101", invite_code="wrong").status_code == 403
    assert _signup(client, "FT0101", invite_code="field-code").status_code == 201

    unknown_team = _signup(client, "FT9999", invite_code="field-code")
    assert unknown_team.status_code == 400
    assert unknown_team.json()["detail"] == "Unknown field team ID"

    client.app.state.settings = client.app.state.settings.model_copy(
        update={"INVITE_CODE_FT": SecretStr("")}
    )
    assert _signup(client, "FT0202", invite_code="field-code").status_code == 403


def test_invite_codes_and_password_policy(client: TestClient):
    assert _signup(client, "RT01", invite_code="wrong").status_code == 403
    assert _signup(client, "RT01", invite_code="retention-code").status_code == 201
    assert _signup(client, "MG01", invite_code="management-code").status_code == 201


def test_signup_can_be_disabled_for_all_roles(client: TestClient):
    client.app.state.settings = client.app.state.settings.model_copy(
        update={"SIGNUP_ENABLED": False}
    )
    for team_id, invite_code in (
        ("FT0101", "field-code"),
        ("RT01", "retention-code"),
        ("MG01", "management-code"),
    ):
        response = _signup(client, team_id, invite_code=invite_code)
        assert response.status_code == 403
        assert response.json()["detail"] == "Sign up is disabled"


def test_auth_config_exposes_only_signup_enabled(client: TestClient):
    response = client.get("/api/auth/config")
    assert response.status_code == 200
    assert response.json() == {"signup_enabled": True}

    client.app.state.settings = client.app.state.settings.model_copy(
        update={"SIGNUP_ENABLED": False}
    )
    response = client.get("/api/auth/config")
    assert response.status_code == 200
    assert response.json() == {"signup_enabled": False}


def test_login_wrong_credentials_and_lockout(client: TestClient):
    assert _signup(client, "FT0101").status_code == 201
    wrong_known = client.post(
        "/api/auth/login",
        json={"team_id": "FT0101", "password": "Wrongpass1"},
    )
    wrong_unknown = client.post(
        "/api/auth/login",
        json={"team_id": "FT9999", "password": "Wrongpass1"},
    )
    assert wrong_known.status_code == wrong_unknown.status_code == 401
    assert wrong_known.json() == wrong_unknown.json()

    for _ in range(4):
        response = client.post(
            "/api/auth/login",
            json={"team_id": "FT0101", "password": "Wrongpass1"},
        )
        assert response.status_code == 401
    locked_correct_password = client.post(
        "/api/auth/login",
        json={"team_id": "FT0101", "password": "Strongpass1"},
    )
    assert locked_correct_password.status_code == 401
    assert locked_correct_password.json() == wrong_known.json()


def test_login_token_and_me_endpoint(client: TestClient):
    assert _signup(client, "FT0101").status_code == 201
    token = _token(client, "FT0101")
    me = client.get("/api/auth/me", headers={"Authorization": f"Bearer {token}"})
    assert me.status_code == 200
    assert me.json() == {"team_id": "FT0101", "name": "User FT0101", "role": "field"}
    assert client.get("/api/auth/me").status_code == 401
    assert client.get("/api/health").status_code == 401


def test_field_alert_scope_and_status_audit(client: TestClient):
    assert _signup(client, "FT0101").status_code == 201
    token = _token(client, "FT0101")
    headers = {"Authorization": f"Bearer {token}"}

    alerts = client.get("/api/tower/alerts", headers=headers)
    assert alerts.status_code == 200
    assert [item["alert_id"] for item in alerts.json()] == [
        "T-A:2026-07-28",
        "T-C:2026-07-28",
    ]
    assert alerts.json()[0]["status"] == "OPEN"
    ml_only_alert = next(item for item in alerts.json() if item["tower_id"] == "T-C")
    assert ml_only_alert["team_id"] == "FT0101"
    assert ml_only_alert["source"] == "ml"

    foreign = client.patch(
        "/api/tower/alerts/T-B:2026-07-28/status",
        headers=headers,
        json={"status": "ACKNOWLEDGED"},
    )
    assert foreign.status_code == 403

    alert_id = "T-A:2026-07-28"
    acknowledged = client.patch(
        f"/api/tower/alerts/{alert_id}/status",
        headers=headers,
        json={"status": "ACKNOWLEDGED", "note": "Investigating"},
    )
    assert acknowledged.status_code == 200
    assert acknowledged.json()["status"] == "ACKNOWLEDGED"
    assert acknowledged.json()["acknowledged_by"] == "FT0101"

    resolved = client.patch(
        f"/api/tower/alerts/{alert_id}/status",
        headers=headers,
        json={"status": "RESOLVED"},
    )
    assert resolved.status_code == 200
    assert resolved.json()["status"] == "RESOLVED"

    reopened = client.patch(
        f"/api/tower/alerts/{alert_id}/status",
        headers=headers,
        json={"status": "ACKNOWLEDGED"},
    )
    assert reopened.status_code == 409

    with client.app.state.session_factory() as session:
        audit = session.scalars(
            select(AlertAudit).where(AlertAudit.alert_id == alert_id).order_by(AlertAudit.id)
        ).all()
    assert [(item.from_status, item.to_status, item.by_team_id) for item in audit] == [
        ("OPEN", "ACKNOWLEDGED", "FT0101"),
        ("ACKNOWLEDGED", "RESOLVED", "FT0101"),
    ]
