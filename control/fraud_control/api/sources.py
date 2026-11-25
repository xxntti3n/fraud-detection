import uuid
from datetime import UTC, datetime

from fastapi import APIRouter, Body, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..models import EntityType, Source
from .deps import get_session, require_role

router = APIRouter(prefix="/api/sources", tags=["sources"])
SOURCE_KINDS = ("sql", "http", "webhook")


@router.get("")
def list_sources(
    session: Session = Depends(get_session), _: dict = Depends(require_role("admin"))
) -> list[dict]:
    rows = session.scalars(select(Source).order_by(Source.name)).all()
    return [
        {
            "id": str(r.id),
            "name": r.name,
            "kind": r.kind,
            "entity_type_id": str(r.entity_type_id),
            "config": r.config_json,
            "enabled": r.enabled,
        }
        for r in rows
    ]


@router.post("", status_code=201)
def create_source(
    payload: dict = Body(...),
    session: Session = Depends(get_session),
    _: dict = Depends(require_role("admin")),
) -> dict:
    name = str(payload.get("name", "")).strip()
    kind = payload.get("kind")
    if not name:
        raise HTTPException(422, "thiếu name")
    if kind not in SOURCE_KINDS:
        raise HTTPException(422, f"kind phải nằm trong {SOURCE_KINDS}")
    entity = session.scalar(
        select(EntityType).where(EntityType.name == str(payload.get("entity_type", "")))
    )
    if entity is None:
        raise HTTPException(422, "entity_type chưa khai báo")
    if session.scalar(select(Source).where(Source.name == name)) is not None:
        raise HTTPException(409, f"source {name!r} đã tồn tại")
    source = Source(
        id=uuid.uuid4(),
        name=name,
        kind=kind,
        config_json=payload.get("config") or {},
        entity_type_id=entity.id,
        enabled=True,
        created_at=datetime.now(UTC),
    )
    session.add(source)
    session.commit()
    return {"id": str(source.id), "name": source.name, "kind": source.kind}
