"""Webhook → `events_inbound_staging`; Job A đọc bảng này bằng postgres-cdc.

Không tự viết client cho Fluss: Apache Fluss 1.0 không có client Python
(PyPI `fluss` là dự án khác; `naivedogger/Fluss-Python-Client` 3 sao, không
đáp ứng tiêu chí), nên chặng webhook→Flink dùng connector CDC có sẵn.
"""

import uuid
from datetime import UTC, datetime

from fastapi import APIRouter, Body, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.orm import Session

from ..models import EventInboundStaging, Source
from .deps import get_session, require_user

router = APIRouter(prefix="/api/ingest", tags=["ingest"])


@router.post("/{source_name}", status_code=202)
def ingest_event(
    source_name: str,
    payload: dict = Body(...),
    session: Session = Depends(get_session),
    _: dict = Depends(require_user),
) -> dict:
    source = session.scalar(select(Source).where(Source.name == source_name))
    if source is None or not source.enabled:
        raise HTTPException(404, f"source {source_name!r} không tồn tại hoặc đã tắt")

    event_id = str(payload.get("event_id") or "").strip()
    if not event_id:
        raise HTTPException(422, "thiếu event_id")

    statement = (
        pg_insert(EventInboundStaging)
        .values(
            id=uuid.uuid4(),
            source_id=source.id,
            event_id=event_id,
            payload=payload,
            received_at=datetime.now(UTC),
        )
        .on_conflict_do_nothing(constraint="uq_events_inbound_source_event")
        .returning(EventInboundStaging.id)
    )
    duplicated = session.execute(statement).first() is None
    session.commit()
    return {"source": source.name, "event_id": event_id, "duplicate": duplicated}
