"""Endpoint mà ba trang UI cần (Task 9): preview SQL, chi tiết alert, traffic."""

import uuid

FORM = {
    "rule_name": "3 lần/10 phút",
    "entity": "driver",
    "mode": "shadow",
    "severity": "high",
    "route": "agent",
    "window": {"type": "sliding", "size": "10m"},
    "all": [
        {"field": "event_type", "op": "eq", "value": "payment"},
        {"field": "amount", "op": "gt", "value": 20000000},
    ],
    "aggregate": {"count": {"gte": 3}},
}

def test_preview_returns_sql_without_creating_a_rule(client):
    before = len(client.get("/api/rules").json())
    res = client.post("/api/rules/preview", json={**FORM, "mode": "enforce"})
    assert res.status_code == 200, res.text
    body = res.json()
    assert "HOP(" in body["sql"]
    assert body["statements"][0].startswith("CREATE TEMPORARY VIEW")
    assert len(client.get("/api/rules").json()) == before, "preview không được tạo rule"

def test_preview_rejects_unknown_column(client):
    res = client.post(
        "/api/rules/preview",
        json={**FORM, "all": [{"field": "amout", "op": "gt", "value": 1}]},
    )
    assert res.status_code == 422 and "amout" in res.text

def test_alert_detail_returns_row(client, session):
    from fraud_control.models import Alert

    session.add(
        Alert(
            verdict_id="verdict-1",
            rule_id=uuid.uuid4(),
            rule_version=1,
            entity_id="d1",
            event_id="e1",
            severity="high",
            decision="needs_review",
            confidence=0.1,
            reasons=["llm_error: response is not a JSON object"],
            status="new",
        )
    )
    session.commit()
    res = client.get("/api/alerts/verdict-1")
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["decision"] == "needs_review"
    assert body["reasons"] == ["llm_error: response is not a JSON object"]
    assert body["status"] == "new"

def test_alert_detail_404s_unknown_verdict(client):
    assert client.get("/api/alerts/khong-co").status_code == 404

def test_traffic_maps_rows_sources_and_jobs(client, session, entity_type, fake_trino, fake_flink):
    from fraud_control.models import Source

    source = Source(
        id=uuid.uuid4(),
        name="webhook-demo",
        kind="webhook",
        config_json={},
        entity_type_id=entity_type.id,
        enabled=True,
    )
    session.add(source)
    session.commit()
    fake_trino.event_rows = [[str(source.id), "2026-01-01 10:00:00.000", 12]]
    fake_trino.hit_rows = [["2026-01-01 10:00:00.000", 3]]
    fake_flink.rows = [{"id": "job-1", "name": "rule-x", "state": "RUNNING"}]

    res = client.get("/api/traffic?minutes=5")
    assert res.status_code == 200, res.text
    body = res.json()
    assert body["events_per_minute"] == [
        {"minute": "2026-01-01 10:00:00.000", "source": "webhook-demo", "events": 12}
    ]
    assert body["hits_per_minute"] == [{"minute": "2026-01-01 10:00:00.000", "hits": 3}]
    assert body["jobs"] == [{"id": "job-1", "name": "rule-x", "state": "RUNNING"}]
    assert body["backlog"] is None
    assert "INTERVAL '5' MINUTE" in fake_trino.queries[0]

def test_traffic_503_when_trino_unavailable(client, fake_trino):
    from fraud_control.traffic import TrafficUnavailable

    fake_trino.error = TrafficUnavailable("trino down")
    res = client.get("/api/traffic")
    assert res.status_code == 503 and "trino down" in res.text

def test_traffic_keeps_data_when_flink_unavailable(client, fake_trino, fake_flink):
    from fraud_control.traffic import TrafficUnavailable

    fake_trino.event_rows = []
    fake_trino.hit_rows = []
    fake_flink.error = TrafficUnavailable("flink down")
    res = client.get("/api/traffic")
    assert res.status_code == 200
    body = res.json()
    assert body["jobs"] == []
    assert "flink down" in body["flink_error"]
