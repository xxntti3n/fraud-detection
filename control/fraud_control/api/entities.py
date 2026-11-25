import uuid
from datetime import UTC, datetime

from fastapi import APIRouter, Body, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..models import EntityType
from .deps import get_session, require_role

router = APIRouter(prefix="/api/entities", tags=["entities"])


@router.get("")
def list_entities(
    session: Session = Depends(get_session), _: dict = Depends(require_role("admin"))
) -> list[dict]:
    rows = session.scalars(select(EntityType).order_by(EntityType.name)).all()
    return [{"id": str(r.id), "name": r.name, "schema": r.schema_json} for r in rows]


@router.post("", status_code=201)
def create_entity(
    payload: dict = Body(...),
    session: Session = Depends(get_session),
    _: dict = Depends(require_role("admin")),
) -> dict:
    name = str(payload.get("name", "")).strip()
    schema = payload.get("schema") or {}
    if not name:
        raise HTTPException(422, "thiếu name")
    if not isinstance(schema.get("properties"), dict):
        raise HTTPException(422, "schema phải có 'properties'")
    if session.scalar(select(EntityType).where(EntityType.name == name)) is not None:
        raise HTTPException(409, f"entity {name!r} đã tồn tại")
    entity = EntityType(
        id=uuid.uuid4(),
        name=name,
        schema_json=schema,
        created_at=datetime.now(UTC),
    )
    session.add(entity)
    session.commit()
    return {"id": str(entity.id), "name": entity.name, "schema": entity.schema_json}
