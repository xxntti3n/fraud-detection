from fastapi import APIRouter, Body, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..models import Alert
from .deps import get_session, require_role, require_user

router = APIRouter(prefix="/api/alerts", tags=["alerts"])
ALERT_STATUSES = ("new", "ack", "dismiss", "resolved")


@router.get("")
def list_alerts(
    status: str | None = None,
    limit: int = 50,
    session: Session = Depends(get_session),
    _: dict = Depends(require_user),
) -> list[dict]:
    query = select(Alert).order_by(Alert.created_at.desc()).limit(min(limit, 200))
    if status:
        query = query.where(Alert.status == status)
    rows = session.scalars(query).all()
    return [
        {
            "verdict_id": a.verdict_id,
            "rule_id": str(a.rule_id) if a.rule_id else None,
            "entity_id": a.entity_id,
            "event_id": a.event_id,
            "severity": a.severity,
            "decision": a.decision,
            "confidence": a.confidence,
            "reasons": a.reasons,
            "status": a.status,
            "created_at": a.created_at,
        }
        for a in rows
    ]


@router.get("/{verdict_id}")
def get_alert(
    verdict_id: str,
    session: Session = Depends(get_session),
    _: dict = Depends(require_user),
) -> dict:
    alert = session.get(Alert, verdict_id)
    if alert is None:
        raise HTTPException(404, "alert không tồn tại")
    return {
        "verdict_id": alert.verdict_id,
        "rule_id": str(alert.rule_id) if alert.rule_id else None,
        "rule_version": alert.rule_version,
        "entity_id": alert.entity_id,
        "event_id": alert.event_id,
        "severity": alert.severity,
        "decision": alert.decision,
        "confidence": alert.confidence,
        "reasons": alert.reasons,
        "status": alert.status,
        "created_at": alert.created_at,
    }


@router.patch("/{verdict_id}")
def update_alert(
    verdict_id: str,
    payload: dict = Body(...),
    session: Session = Depends(get_session),
    _: dict = Depends(require_role("analyst", "admin")),
) -> dict:
    alert = session.get(Alert, verdict_id)
    if alert is None:
        raise HTTPException(404, "alert không tồn tại")
    status = payload.get("status")
    if status not in ALERT_STATUSES:
        raise HTTPException(422, f"status phải nằm trong {ALERT_STATUSES}")
    alert.status = status
    session.commit()
    return {"verdict_id": alert.verdict_id, "status": alert.status}
