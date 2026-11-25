"""Vòng đời rule: form → SQL → EXPLAIN → job. Mỗi rule chỉ giữ đúng một job đang chạy."""

import re
import uuid
from datetime import UTC, datetime
from pathlib import Path

from fastapi import APIRouter, Body, Depends, HTTPException
from pydantic import ValidationError
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from ..config import get_settings
from ..models import Backtest, EntityType, Rule, RuleDeployment, RuleVersion
from ..rule_sql import RuleForm, build_rule_sql, validate_form
from ..sql_gateway import SqlError, SqlGateway
from .deps import get_gateway, get_session, require_role

router = APIRouter(prefix="/api/rules", tags=["rules"])
MAX_RUNNING_RULES = 50
# Khối chạy được trong khung job B (jobs/sql/20_job_b_template.sql); rule SQL nối sau.
TEMPLATE_BLOCKS = (
    ("-- >>> session begin", "-- >>> session end"),
    ("-- >>> logic begin", "-- >>> logic end"),
)


@router.get("")
def list_rules(
    session: Session = Depends(get_session), _: dict = Depends(require_role("analyst", "admin"))
) -> list[dict]:
    rules = session.scalars(select(Rule).order_by(Rule.created_at.desc())).all()
    return [_rule_out(rule) for rule in rules]


@router.post("", status_code=201)
def create_rule(
    payload: dict = Body(...),
    session: Session = Depends(get_session),
    user: dict = Depends(require_role("analyst", "admin")),
) -> dict:
    entity = _entity(session, str(payload.get("entity", "")))
    form = _form({**payload, "mode": "shadow"}, entity)
    rule = Rule(
        id=uuid.uuid4(),
        name=form.rule_name,
        entity_type_id=entity.id,
        form_json=form.model_dump(),
        sql_text="",
        mode="shadow",
        severity=form.severity,
        route=form.route,
        enabled=True,
        current_version=1,
        created_at=_now(),
        updated_at=_now(),
    )
    rule.sql_text = _sql(form, rule, 1)
    session.add(rule)
    _add_version(session, rule, form, user)
    session.commit()
    return _rule_out(rule)


@router.post("/preview")
def preview_rule(
    payload: dict = Body(...),
    session: Session = Depends(get_session),
    _: dict = Depends(require_role("analyst", "admin")),
) -> dict:
    """SQL mà rule sẽ chạy — trang /rules hiện trước khi analyst bấm tạo (không ghi DB)."""
    entity = _entity(session, str(payload.get("entity", "")))
    form = _form(payload, entity)
    sql = build_rule_sql(form, "preview", 1)
    return {"sql": "\n\n".join(sql.statements), "statements": sql.statements}


@router.put("/{rule_id}")
def update_rule(
    rule_id: str,
    payload: dict = Body(...),
    session: Session = Depends(get_session),
    user: dict = Depends(require_role("analyst", "admin")),
) -> dict:
    rule = _rule_or_404(session, rule_id)
    form = _form({**payload, "mode": rule.mode}, _entity_of(session, rule))
    _revise(session, rule, form, user)
    return _rule_out(rule)


@router.post("/{rule_id}/mode")
def set_mode(
    rule_id: str,
    payload: dict = Body(...),
    session: Session = Depends(get_session),
    user: dict = Depends(require_role("analyst", "admin")),
) -> dict:
    """Đổi shadow→enforce là endpoint riêng, và là một version mới."""
    rule = _rule_or_404(session, rule_id)
    mode = payload.get("mode")
    if mode not in ("shadow", "enforce"):
        raise HTTPException(422, "mode phải là 'shadow' hoặc 'enforce'")
    if mode != rule.mode:
        form = _form({**rule.form_json, "mode": mode}, _entity_of(session, rule))
        _revise(session, rule, form, user, mode=mode)
    return _rule_out(rule)


@router.post("/{rule_id}/publish")
def publish_rule(
    rule_id: str,
    session: Session = Depends(get_session),
    gateway: SqlGateway = Depends(get_gateway),
    _: dict = Depends(require_role("analyst", "admin")),
) -> dict:
    rule = _rule_or_404(session, rule_id)
    running = (
        session.scalar(
            select(func.count())
            .select_from(RuleDeployment)
            .where(RuleDeployment.status == "running")
        )
        or 0
    )
    if running >= MAX_RUNNING_RULES:
        raise HTTPException(
            422, f"đã có {MAX_RUNNING_RULES} rule đang chạy, dừng bớt trước khi publish"
        )

    form = _form({**rule.form_json, "mode": rule.mode}, _entity_of(session, rule))
    sql = build_rule_sql(form, str(rule.id), rule.current_version)
    statements = _job_statements(sql.statements)
    try:
        gateway.explain(statements)
        job_id = gateway.submit(
            statements, f"rule-{rule.id}-v{rule.current_version}"
        )
    except SqlError as exc:
        raise HTTPException(422, f"SQL không hợp lệ: {exc}") from exc

    previous = session.scalar(
        select(RuleDeployment).where(
            RuleDeployment.rule_id == rule.id,
            RuleDeployment.status == "running",
        )
    )
    if previous is not None:
        gateway.cancel(previous.flink_job_id)
        previous.status = "superseded"
        previous.stopped_at = _now()

    deployment = RuleDeployment(
        id=uuid.uuid4(),
        rule_id=rule.id,
        rule_version=rule.current_version,
        flink_job_id=job_id,
        runtime_mode="streaming",
        status="running",
        submitted_at=_now(),
    )
    session.add(deployment)
    session.commit()
    return {
        "deployment_id": str(deployment.id),
        "flink_job_id": job_id,
        "rule_id": str(rule.id),
        "rule_version": rule.current_version,
    }


@router.post("/{rule_id}/stop")
def stop_rule(
    rule_id: str,
    session: Session = Depends(get_session),
    gateway: SqlGateway = Depends(get_gateway),
    _: dict = Depends(require_role("analyst", "admin")),
) -> dict:
    rule = _rule_or_404(session, rule_id)
    running = session.scalars(
        select(RuleDeployment).where(
            RuleDeployment.rule_id == rule.id,
            RuleDeployment.status == "running",
        )
    ).all()
    if not running:
        raise HTTPException(422, "rule không có job đang chạy")
    for deployment in running:
        gateway.cancel(deployment.flink_job_id)
        deployment.status = "stopped"
        deployment.stopped_at = _now()
    session.commit()
    return {"rule_id": str(rule.id), "stopped": len(running)}


@router.post("/{rule_id}/backtest", status_code=202)
def backtest_rule(
    rule_id: str,
    session: Session = Depends(get_session),
    gateway: SqlGateway = Depends(get_gateway),
    _: dict = Depends(require_role("analyst", "admin")),
) -> dict:
    """v1: submit job backtest và trả về id; đọc kết quả là việc của Trino (gateway không đọc được)."""
    rule = _rule_or_404(session, rule_id)
    form = _form({**rule.form_json, "mode": rule.mode}, _entity_of(session, rule))
    sql = build_rule_sql(form, str(rule.id), rule.current_version)
    statements = _job_statements(sql.statements)
    try:
        gateway.explain(statements)
        job_id = gateway.submit(statements, f"backtest-{rule.id}-v{rule.current_version}")
    except SqlError as exc:
        raise HTTPException(422, f"SQL không hợp lệ: {exc}") from exc
    backtest = Backtest(
        id=uuid.uuid4(),
        rule_id=rule.id,
        rule_version=rule.current_version,
        flink_job_id=job_id,
        status="submitted",
        created_at=_now(),
    )
    session.add(backtest)
    session.commit()
    return {"backtest_id": str(backtest.id), "flink_job_id": job_id}


@router.get("/{rule_id}/versions")
def list_versions(
    rule_id: str,
    session: Session = Depends(get_session),
    _: dict = Depends(require_role("analyst", "admin")),
) -> list[dict]:
    rule = _rule_or_404(session, rule_id)
    versions = session.scalars(
        select(RuleVersion)
        .where(RuleVersion.rule_id == rule.id)
        .order_by(RuleVersion.version.desc())
    ).all()
    return [
        {
            "version": version.version,
            "sql_text": version.sql_text,
            "created_by": version.created_by,
            "created_at": version.created_at,
        }
        for version in versions
    ]


# -- helpers ------------------------------------------------------------------


def _now() -> datetime:
    return datetime.now(UTC)


def _entity(session: Session, name: str) -> EntityType:
    entity = session.scalar(select(EntityType).where(EntityType.name == name))
    if entity is None:
        raise HTTPException(422, f"entity {name!r} chưa khai báo")
    return entity


def _entity_of(session: Session, rule: Rule) -> EntityType:
    return session.get(EntityType, rule.entity_type_id)


def _form(payload: dict, entity: EntityType) -> RuleForm:
    try:
        return validate_form(payload, entity.schema_json or {})
    except ValidationError as exc:
        raise HTTPException(422, detail=[
            {"loc": list(error["loc"]), "msg": error["msg"], "type": error["type"]}
            for error in exc.errors()
        ]) from exc


def _rule_or_404(session: Session, rule_id: str) -> Rule:
    try:
        rule = session.get(Rule, uuid.UUID(rule_id))
    except ValueError:
        rule = None
    if rule is None:
        raise HTTPException(404, "rule không tồn tại")
    return rule


def _job_statements(rule_statements: list[str]) -> list[str]:
    """Khung job B đứng trước SQL của rule: thiếu nó thì job không có nguồn `events_normalized`
    và mất bảng dedupe (spec §9)."""
    path = get_settings().job_b_template_path
    text = Path(path).read_text(encoding="utf-8")
    template: list[str] = []
    for begin, end in TEMPLATE_BLOCKS:
        if begin not in text or end not in text:
            raise RuntimeError(f"khung job B thiếu marker {begin!r}: {path}")
        body = text[text.index(begin) + len(begin) : text.index(end)]
        template += [s.strip() for s in re.sub(r"(?m)^\s*--.*$", "", body).split(";") if s.strip()]
    return template + rule_statements


def _sql(form: RuleForm, rule: Rule, version: int) -> str:
    return "\n\n".join(build_rule_sql(form, str(rule.id), version).statements)


def _add_version(session: Session, rule: Rule, form: RuleForm, user: dict) -> None:
    session.add(
        RuleVersion(
            id=uuid.uuid4(),
            rule_id=rule.id,
            version=rule.current_version,
            form_json=form.model_dump(),
            sql_text=rule.sql_text,
            created_by=user["sub"],
            created_at=_now(),
        )
    )


def _revise(
    session: Session, rule: Rule, form: RuleForm, user: dict, mode: str | None = None
) -> None:
    rule.current_version += 1
    rule.name = form.rule_name
    rule.severity = form.severity
    rule.route = form.route
    rule.form_json = form.model_dump()
    if mode is not None:
        rule.mode = mode
    rule.sql_text = _sql(form, rule, rule.current_version)
    rule.updated_at = _now()
    _add_version(session, rule, form, user)
    session.commit()


def _rule_out(rule: Rule) -> dict:
    return {
        "id": str(rule.id),
        "name": rule.name,
        "mode": rule.mode,
        "severity": rule.severity,
        "route": rule.route,
        "current_version": rule.current_version,
        "sql_text": rule.sql_text,
    }
