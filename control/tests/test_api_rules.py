import uuid
from datetime import datetime

FORM = {
    "rule_name": "3 lần/phút",
    "entity": "driver",
    "mode": "shadow",
    "severity": "high",
    "route": "agent",
    "window": {"type": "sliding", "size": "10m"},
    "all": [
        {"field": "event_type", "op": "eq", "value": "payment"},
        {"field": "amount", "op": "gt", "value": 20000000},
    ],
    "aggregate": {"count": {"gte": 3}, "sum": {"field": "amount", "gte": 50000000}},
}


def create_rule(client):
    res = client.post("/api/rules", json=FORM)
    assert res.status_code == 201, res.text
    return res.json()


def test_new_rule_is_always_shadow(client):
    r = client.post("/api/rules", json={**FORM, "mode": "enforce"}).json()
    assert r["mode"] == "shadow"


def test_publish_explains_then_submits(client, fake_gateway):
    rule = create_rule(client)
    res = client.post(f"/api/rules/{rule['id']}/publish")
    assert res.status_code == 200
    assert fake_gateway.explained[-1]
    assert res.json()["flink_job_id"] == fake_gateway.jobs[-1]


def test_publish_prepends_job_b_template(client, fake_gateway):
    rule = create_rule(client)
    res = client.post(f"/api/rules/{rule['id']}/publish")
    assert res.status_code == 200, res.text
    explained = fake_gateway.explained[-1]
    assert explained[:2] == ["USE CATALOG fluss", "USE fraud"], "khung session đứng trước"
    assert any("ROW_NUMBER() OVER" in sql for sql in explained), "có bảng dedupe"
    assert explained[-1].startswith("INSERT INTO lake.gold.rule_hits")


def test_publish_surfaces_sql_error_as_422(client, fake_gateway):
    from fraud_control.sql_gateway import SqlError

    rule = create_rule(client)
    fake_gateway.explain_error = SqlError("line 4: column 'amout' not found")
    res = client.post(f"/api/rules/{rule['id']}/publish")
    assert res.status_code == 422 and "amout" in res.text
    assert fake_gateway.jobs == []


def test_republish_cancels_previous_job(client, fake_gateway):
    rule = create_rule(client)
    first = client.post(f"/api/rules/{rule['id']}/publish").json()
    client.put(f"/api/rules/{rule['id']}", json={**FORM, "rule_name": "v2"})
    second = client.post(f"/api/rules/{rule['id']}/publish").json()
    assert fake_gateway.cancelled == [first["flink_job_id"]]
    assert second["flink_job_id"] != first["flink_job_id"]


def test_republish_keeps_old_job_when_new_explain_fails(client, fake_gateway):
    from fraud_control.sql_gateway import SqlError

    rule = create_rule(client)
    first = client.post(f"/api/rules/{rule['id']}/publish").json()
    fake_gateway.explain_error = SqlError("boom")
    assert client.post(f"/api/rules/{rule['id']}/publish").status_code == 422
    assert fake_gateway.cancelled == []
    assert fake_gateway.status(first["flink_job_id"]) == "RUNNING"


def test_publish_rejects_51st_running_rule(client, session, entity_type):
    from fraud_control.models import Rule, RuleDeployment

    for i in range(50):
        r = Rule(
            id=uuid.uuid4(),
            name=f"r{i}",
            entity_type_id=entity_type.id,
            form_json=FORM,
            sql_text="SELECT 1",
            mode="shadow",
            severity="low",
            route="queue",
            enabled=True,
            current_version=1,
            created_at=datetime.now(),
            updated_at=datetime.now(),
        )
        session.add(r)
        session.flush()
        session.add(
            RuleDeployment(
                id=uuid.uuid4(),
                rule_id=r.id,
                rule_version=1,
                flink_job_id=f"job-{i}",
                status="running",
            )
        )
    session.commit()

    rule = create_rule(client)
    res = client.post(f"/api/rules/{rule['id']}/publish")
    assert res.status_code == 422 and "50" in res.text


def test_put_appends_a_version_and_keeps_mode(client):
    rule = create_rule(client)
    client.post(f"/api/rules/{rule['id']}/publish")
    client.put(f"/api/rules/{rule['id']}", json={**FORM, "rule_name": "v2", "mode": "enforce"})
    versions = client.get(f"/api/rules/{rule['id']}/versions").json()
    assert [v["version"] for v in versions] == [2, 1]
    assert client.get("/api/rules").json()[0]["mode"] == "shadow"


def test_mode_endpoint_is_the_only_way_to_enforce(client):
    rule = create_rule(client)
    res = client.post(f"/api/rules/{rule['id']}/mode", json={"mode": "enforce"})
    assert res.status_code == 200 and res.json()["mode"] == "enforce"
    publish = client.post(f"/api/rules/{rule['id']}/publish").json()
    sql = client.get(f"/api/rules/{rule['id']}/versions").json()[0]["sql_text"]
    assert "detect_candidates" in sql
    assert publish["flink_job_id"]
