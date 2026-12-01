from __future__ import annotations

from datetime import datetime, timedelta, timezone

import bcrypt
import jwt

from backend.settings import Settings

JWT_ALGORITHM = "HS256"
PASSWORD_MAX_BYTES = 72


def validate_password(password: str) -> None:
    try:
        encoded = password.encode("utf-8")
    except UnicodeEncodeError:
        raise ValueError("Password must contain valid Unicode text") from None
    if len(password) < 8 or not any(char.isalpha() for char in password) or not any(
        char.isdigit() for char in password
    ):
        raise ValueError("Password must be at least 8 characters and include a letter and a digit")
    if len(encoded) > PASSWORD_MAX_BYTES:
        raise ValueError("Password must be at most 72 UTF-8 bytes")


def hash_password(password: str) -> str:
    validate_password(password)
    return bcrypt.hashpw(password.encode("utf-8"), bcrypt.gensalt()).decode("ascii")


def verify_password(password: str, password_hash: str) -> bool:
    try:
        encoded_password = password.encode("utf-8")
        if len(encoded_password) > PASSWORD_MAX_BYTES:
            return False
        return bcrypt.checkpw(
            encoded_password,
            password_hash.encode("ascii"),
        )
    except (UnicodeEncodeError, ValueError):
        return False


def create_access_token(team_id: str, role: str, settings: Settings) -> str:
    expires_at = datetime.now(timezone.utc) + timedelta(
        minutes=settings.JWT_EXPIRE_MINUTES
    )
    return jwt.encode(
        {"sub": team_id, "role": role, "exp": expires_at},
        settings.JWT_SECRET.get_secret_value(),
        algorithm=JWT_ALGORITHM,
    )
