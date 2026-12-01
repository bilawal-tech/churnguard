from __future__ import annotations

from datetime import date, datetime, timezone
from pathlib import Path
from typing import Annotated, Any

import pyarrow as pa
import pyarrow.dataset as ds
from fastapi import APIRouter, Depends, HTTPException, status
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.orm import Session

from backend.db import get_db
from backend.dependencies import get_current_user, require_roles, get_settings
from backend.models import AlertAudit, AlertState, User
from backend.settings import Settings

router = APIRouter(prefix="/api/tower", tags=["tower"])


class AlertStatusUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")

    status: str
    note: str | None = Field(default=None, max_length=4000)


def _read_parquet(path: Path, required_columns: set[str]) -> list[dict[str, Any]]:
    if not path.exists():
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Alert data is unavailable",
        )
    try:
        dataset = ds.dataset(str(path), format="parquet")
        missing = required_columns.difference(dataset.schema.names)
        if missing:
            raise HTTPException(
                status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                detail="Alert data is missing required columns",
            )
        return dataset.to_table().to_pylist()
    except (OSError, pa.ArrowException, ValueError):
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Alert data could not be read",
        ) from None


def _as_date(value: Any) -> str:
    if isinstance(value, datetime):
        return value.date().isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, str) and value:
        return value[:10]
    raise HTTPException(
        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
        detail="Alert data is missing its date",
    )


def _alert_sources(settings: Settings) -> list[dict[str, Any]]:
    combined_path = settings.UI_DATA_DIR / settings.TOWER_ALERTS_COMBINED_PARQUET
    if combined_path.exists():
        raw_alerts = _read_parquet(combined_path, {"tower_id", "final_severity"})
        snapshots = _read_parquet(
            settings.UI_DATA_DIR / settings.TOWER_STATUS_PARQUET,
            {"tower_id", "as_of_date"},
        )
        snapshots_by_tower = {row["tower_id"]: row for row in snapshots}
        alerts: list[dict[str, Any]] = []
        for row in raw_alerts:
            if row.get("final_severity") is None:
                continue
            tower_id = row["tower_id"]
            snapshot = snapshots_by_tower.get(tower_id)
            if snapshot is None:
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail="Alert date or tower assignment is unavailable",
                )
            alert = {
                key: value
                for key, value in row.items()
                if key not in {"status", "team_id"}
            }
            alert.update(
                {
                    "tower_id": tower_id,
                    "alert_id": f"{tower_id}:{_as_date(snapshot.get('as_of_date'))}",
                    "as_of_date": _as_date(snapshot.get("as_of_date")),
                    "severity": row.get("final_severity"),
                    "team_id": row.get("team_id") or snapshot.get("team_id"),
                    "city": snapshot.get("city"),
                    "zone": snapshot.get("zone"),
                    "tower_status": snapshot.get("status"),
                    "source": row.get("source") or "tower_alerts_combined",
                }
            )
            alerts.append(alert)
        return alerts

    fallback_path = settings.UI_DATA_DIR / settings.TOWER_RISK_PARQUET
    raw_alerts = _read_parquet(
        fallback_path,
        {"tower_id", "event_date", "severity", "team_id"},
    )
    alerts = []
    for row in raw_alerts:
        event_date = _as_date(row.get("event_date"))
        alert = {key: value for key, value in row.items() if key != "status"}
        alert.update(
            {
                "alert_id": f"{row['tower_id']}:{event_date}",
                "as_of_date": event_date,
                "tower_status": row.get("health"),
                "source": row.get("source") or "tower_risk",
            }
        )
        alerts.append(alert)
    return alerts


def _get_alert(
    alert_id: str,
    settings: Settings,
) -> dict[str, Any]:
    for alert in _alert_sources(settings):
        if alert["alert_id"] == alert_id:
            return alert
    raise HTTPException(status_code=404, detail="Alert not found")


def _with_state(alert: dict[str, Any], state: AlertState | None) -> dict[str, Any]:
    result = dict(alert)
    result.update(
        {
            "status": state.status if state is not None else "OPEN",
            "acknowledged_by": state.acknowledged_by if state is not None else None,
            "acknowledged_at": state.acknowledged_at if state is not None else None,
            "resolved_by": state.resolved_by if state is not None else None,
            "resolved_at": state.resolved_at if state is not None else None,
            "note": state.note if state is not None else None,
        }
    )
    return result


@router.get("/alerts")
def list_alerts(
    user: Annotated[
        User,
        Depends(require_roles("field", "retention", "management")),
    ],
    session: Annotated[Session, Depends(get_db)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> list[dict[str, Any]]:
    alerts = _alert_sources(settings)
    if user.role == "field":
        alerts = [alert for alert in alerts if alert.get("team_id") == user.team_id]

    alert_ids = [alert["alert_id"] for alert in alerts]
    states = (
        session.scalars(select(AlertState).where(AlertState.alert_id.in_(alert_ids))).all()
        if alert_ids
        else []
    )
    states_by_id = {state.alert_id: state for state in states}
    return [_with_state(alert, states_by_id.get(alert["alert_id"])) for alert in alerts]


@router.patch("/alerts/{alert_id}/status")
def change_alert_status(
    alert_id: str,
    body: AlertStatusUpdate,
    user: Annotated[User, Depends(get_current_user)],
    session: Annotated[Session, Depends(get_db)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> dict[str, Any]:
    if user.role not in {"field", "management"}:
        raise HTTPException(status_code=403, detail="Insufficient role")

    alert = _get_alert(alert_id, settings)
    if user.role == "field" and alert.get("team_id") != user.team_id:
        raise HTTPException(status_code=403, detail="Insufficient role")

    if body.status not in {"OPEN", "ACKNOWLEDGED", "RESOLVED"}:
        raise HTTPException(status_code=400, detail="Invalid alert status")

    state = session.scalar(select(AlertState).where(AlertState.alert_id == alert_id))
    current_status = state.status if state is not None else "OPEN"
    allowed_next = {
        "OPEN": {"ACKNOWLEDGED", "RESOLVED"},
        "ACKNOWLEDGED": {"RESOLVED"},
        "RESOLVED": set(),
    }
    if body.status not in allowed_next.get(current_status, set()):
        raise HTTPException(status_code=409, detail="Invalid alert status transition")

    now = datetime.now(timezone.utc)
    if state is None:
        state = AlertState(alert_id=alert_id, status=body.status)
        session.add(state)
    state.status = body.status
    state.note = body.note if body.note is not None else state.note
    state.updated_at = now
    if body.status == "ACKNOWLEDGED":
        state.acknowledged_by = user.team_id
        state.acknowledged_at = now
    else:
        state.resolved_by = user.team_id
        state.resolved_at = now

    session.add(
        AlertAudit(
            alert_id=alert_id,
            from_status=current_status,
            to_status=body.status,
            by_team_id=user.team_id,
            at=now,
        )
    )
    try:
        session.commit()
    except IntegrityError:
        session.rollback()
        raise HTTPException(
            status_code=409,
            detail="Alert status changed concurrently; refresh and retry",
        ) from None
    session.refresh(state)
    return _with_state(alert, state)
