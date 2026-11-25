import uuid

import pytest
from sqlalchemy import select

from fraud_control.models import EventInboundStaging, Source

EVENT = {
    "event_id": "e1",
    "entity_id": "driver-1",
    "event_type": "payment",
    "amount": 100,
    "ts_event": "2026-11-26T10:00:00Z",
}


@pytest.fixture()
def payments(session, entity_type):
    source = Source(
        id=uuid.uuid4(),
        name="payments",
        kind="webhook",
        config_json={},
        entity_type_id=entity_type.id,
        enabled=True,
    )
    session.add(source)
    session.commit()
    return source


def test_unknown_source_is_404(client):
    assert client.post("/api/ingest/khong-co", json=EVENT).status_code == 404


def test_missing_event_id_is_422(client, payments):
    payload = {k: v for k, v in EVENT.items() if k != "event_id"}
    assert client.post("/api/ingest/payments", json=payload).status_code == 422


def test_valid_event_is_stored_for_cdc(client, session, payments):
    res = client.post("/api/ingest/payments", json=EVENT)
    assert res.status_code == 202
    rows = session.scalars(select(EventInboundStaging)).all()
    assert len(rows) == 1
    assert rows[0].source_id == payments.id and rows[0].event_id == "e1"
    assert rows[0].payload["amount"] == 100


def test_duplicate_event_id_is_idempotent(client, session, payments):
    assert client.post("/api/ingest/payments", json=EVENT).status_code == 202
    res = client.post("/api/ingest/payments", json=EVENT)
    assert res.status_code == 202 and res.json()["duplicate"] is True
    assert len(session.scalars(select(EventInboundStaging)).all()) == 1
