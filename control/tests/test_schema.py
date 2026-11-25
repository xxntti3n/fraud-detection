import uuid
from datetime import datetime

import pytest
from sqlalchemy import text
from sqlalchemy.exc import IntegrityError

from fraud_control.models import Alert, RuleVersion


def test_rule_version_row_cannot_be_updated(session, rule):
    rv = RuleVersion(
        id=uuid.uuid4(),
        rule_id=rule.id,
        version=1,
        form_json={"window": "1m"},
        sql_text="SELECT 1",
        created_by="analyst@example.com",
        created_at=datetime.now(),
    )
    session.add(rv)
    session.commit()

    with pytest.raises(IntegrityError):
        session.execute(
            text("UPDATE rule_versions SET sql_text = 'SELECT 2' WHERE id = :id"),
            {"id": rv.id},
        )
        session.commit()
    session.rollback()


def test_rule_version_row_cannot_be_deleted(session, rule):
    rv = RuleVersion(
        id=uuid.uuid4(),
        rule_id=rule.id,
        version=1,
        form_json={},
        sql_text="SELECT 1",
        created_by="analyst@example.com",
        created_at=datetime.now(),
    )
    session.add(rv)
    session.commit()

    with pytest.raises(IntegrityError):
        session.execute(text("DELETE FROM rule_versions WHERE id = :id"), {"id": rv.id})
        session.commit()
    session.rollback()


def test_alert_upsert_by_verdict_id_keeps_one_row(session, rule):
    def alert(decision: str, confidence: float) -> Alert:
        return Alert(
            verdict_id="v1",
            rule_id=rule.id,
            rule_version=1,
            entity_id="driver-42",
            event_id="e-1",
            severity="high",
            decision=decision,
            confidence=confidence,
            reasons=[],
            status="open",
            created_at=datetime.now(),
        )

    session.merge(alert("confirm", 0.91))
    session.commit()
    session.merge(alert("dismiss", 0.12))
    session.commit()

    rows = session.query(Alert).all()
    assert len(rows) == 1
    assert rows[0].decision == "dismiss"
    assert rows[0].confidence == pytest.approx(0.12)
