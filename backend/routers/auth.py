from __future__ import annotations

import hmac
from datetime import datetime, timedelta, timezone
from typing import Annotated

import pyarrow as pa
import pyarrow.dataset as ds
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.db import get_db
from backend.dependencies import get_current_user, get_settings
from backend.models import User
from backend.security import create_access_token, hash_password, verify_password
from backend.settings import Settings

router = APIRouter(prefix="/api/auth", tags=["auth"])
GENERIC_LOGIN_ERROR = "Invalid team ID or password"


class SignupRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    team_id: str = Field(min_length=2, max_length=32)
    name: str = Field(min_length=1, max_length=120)
    password: str
    invite_code: str | None = None


class LoginRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    team_id: str = Field(min_length=2, max_length=32)
    password: str


class UserResponse(BaseModel):
    team_id: str
    name: str
    role: str


class AuthResponse(BaseModel):
    access_token: str
    token_type: str = "bearer"
    user: UserResponse


def _role_for_team_id(team_id: str) -> str:
    prefix_roles = {"FT": "field", "RT": "retention", "MG": "management"}
    try:
        return prefix_roles[team_id[:2]]
    except KeyError:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail="team_id must start with FT, RT, or MG",
        ) from None


def _field_team_exists(settings: Settings, team_id: str) -> bool:
    dataset_path = settings.SILVER_DIR / settings.DIM_FIELD_TEAM_DATASET
    if not dataset_path.exists():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Field-team data is unavailable",
        )
    try:
        dataset = ds.dataset(str(dataset_path), format="parquet")
        if "team_id" not in dataset.schema.names:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Field-team data is missing the team_id column",
            )
        values = dataset.to_table(columns=["team_id"]).column("team_id").to_pylist()
    except (OSError, pa.ArrowException, ValueError):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Field-team data could not be read",
        ) from None
    return team_id in values


def _utc_datetime(value: datetime) -> datetime:
    if value.tzinfo is None:
        return value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


@router.post("/signup", response_model=AuthResponse, status_code=status.HTTP_201_CREATED)
def signup(
    body: SignupRequest,
    session: Annotated[Session, Depends(get_db)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> AuthResponse:
    if not settings.SIGNUP_ENABLED:
        raise HTTPException(status_code=403, detail="Sign up is disabled")

    team_id = body.team_id.strip().upper()
    name = body.name.strip()
    if not name:
        raise HTTPException(status_code=400, detail="Name must not be blank")
    role = _role_for_team_id(team_id)

    expected_code = {
        "field": settings.INVITE_CODE_FT,
        "retention": settings.INVITE_CODE_RT,
        "management": settings.INVITE_CODE_MG,
    }[role].get_secret_value()
    if not expected_code or not body.invite_code or not hmac.compare_digest(
        body.invite_code, expected_code
    ):
        raise HTTPException(status_code=403, detail="Invalid invite code")

    if role == "field":
        if not _field_team_exists(settings, team_id):
            raise HTTPException(status_code=400, detail="Unknown field team ID")

    try:
        password_hash = hash_password(body.password)
    except ValueError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from None

    if session.scalar(select(User.id).where(User.team_id == team_id)) is not None:
        raise HTTPException(status_code=409, detail="team_id is already registered")

    user = User(team_id=team_id, name=name, role=role, password_hash=password_hash)
    session.add(user)
    try:
        session.commit()
    except IntegrityError:
        session.rollback()
        raise HTTPException(status_code=409, detail="team_id is already registered") from None

    return AuthResponse(
        access_token=create_access_token(team_id, role, settings),
        user=UserResponse(team_id=team_id, name=name, role=role),
    )


@router.get("/config")
def auth_config(
    settings: Annotated[Settings, Depends(get_settings)],
) -> dict[str, bool]:
    return {"signup_enabled": settings.SIGNUP_ENABLED}


@router.post("/login", response_model=AuthResponse)
def login(
    body: LoginRequest,
    session: Annotated[Session, Depends(get_db)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> AuthResponse:
    team_id = body.team_id.strip().upper()
    user = session.scalar(select(User).where(User.team_id == team_id))
    if user is None:
        raise HTTPException(status_code=401, detail=GENERIC_LOGIN_ERROR)

    now = datetime.now(timezone.utc)
    if user.locked_until is not None:
        locked_until = _utc_datetime(user.locked_until)
        if locked_until > now:
            raise HTTPException(status_code=401, detail=GENERIC_LOGIN_ERROR)
        user.failed_attempts = 0
        user.locked_until = None

    if not verify_password(body.password, user.password_hash):
        user.failed_attempts += 1
        if user.failed_attempts >= settings.LOCKOUT_ATTEMPTS:
            user.locked_until = now + timedelta(minutes=settings.LOCKOUT_MINUTES)
        session.commit()
        raise HTTPException(status_code=401, detail=GENERIC_LOGIN_ERROR)

    user.failed_attempts = 0
    user.locked_until = None
    session.commit()
    return AuthResponse(
        access_token=create_access_token(user.team_id, user.role, settings),
        user=UserResponse(team_id=user.team_id, name=user.name, role=user.role),
    )


@router.get("/me", response_model=UserResponse)
def get_me(user: Annotated[User, Depends(get_current_user)]) -> UserResponse:
    return UserResponse(team_id=user.team_id, name=user.name, role=user.role)
