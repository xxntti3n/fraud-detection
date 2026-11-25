import json

import httpx
import pytest

from fraud_control.sql_gateway import SqlError, SqlGateway

STATEMENTS = [
    "CREATE TEMPORARY VIEW hits AS SELECT 1",
    "INSERT INTO rule_hits SELECT 1",
    "INSERT INTO detect_candidates SELECT 1",
]


def gateway(handler):
    client = httpx.Client(transport=httpx.MockTransport(handler), base_url="http://gw")
    return SqlGateway("http://gw", "http://jm:8081", client=client)


def session_and_result(payload=None, error=None, seen=None):
    """Handler giả lập gateway: session, statements, result/0."""

    def handler(req):
        if seen is not None:
            seen.append(req)
        if req.url.path == "/v1/sessions":
            return httpx.Response(200, json={"sessionHandle": "s1"})
        if req.url.path.endswith("/statements"):
            return httpx.Response(200, json={"operationHandle": "op1"})
        if "/result/0" in req.url.path:
            if error is not None:
                return httpx.Response(400, json={"errors": [{"message": error}]})
            return httpx.Response(200, json=payload or {"resultType": "EOS"})
        return httpx.Response(404, json={"errors": [{"message": "no route"}]})

    return handler


def job_payload(job_id="job-abc"):
    return {
        "resultType": "PAYLOAD",
        "results": {"data": [{"kind": "INSERT", "fields": [job_id]}]},
    }


def statements_sent(seen):
    out = []
    for req in seen:
        if req.url.path.endswith("/statements"):
            out.append(json.loads(req.content)["statement"])
    return out


def test_two_inserts_become_one_statement_set():
    seen = []
    gw = gateway(session_and_result(payload=job_payload(), seen=seen))
    assert gw.submit(STATEMENTS, "rule r1") == "job-abc"

    sent = statements_sent(seen)
    assert sent[0].startswith("CREATE TEMPORARY VIEW")
    assert len(sent) == 2, "DDL chạy riêng, hai INSERT gộp thành một job"
    assert sent[1].startswith("EXECUTE STATEMENT SET BEGIN")
    assert sent[1].count("INSERT INTO") == 2


def test_single_insert_is_submitted_as_is():
    seen = []
    gw = gateway(session_and_result(payload=job_payload(), seen=seen))
    gw.submit(STATEMENTS[:2], "rule r1")
    assert statements_sent(seen)[-1] == "INSERT INTO rule_hits SELECT 1"


def test_explain_raises_sql_error_with_gateway_message():
    gw = gateway(session_and_result(error="line 4: column 'amout' not found"))
    with pytest.raises(SqlError) as exc:
        gw.explain(STATEMENTS)
    assert "amout" in str(exc.value)


def test_explain_passes_when_gateway_returns_plan():
    gw = gateway(session_and_result(payload={"resultType": "PAYLOAD", "results": {"data": []}}))
    gw.explain(STATEMENTS)


def test_cancel_patches_the_job_on_the_jobmanager():
    seen = []

    def handler(req):
        seen.append(req)
        return httpx.Response(202, json={})

    gateway(handler).cancel("job-1")
    assert [(r.method, str(r.url)) for r in seen] == [
        ("PATCH", "http://jm:8081/jobs/job-1?mode=cancel")
    ]


def test_status_reads_job_state():
    def handler(req):
        return httpx.Response(200, json={"jid": "job-1", "state": "RUNNING"})

    assert gateway(handler).status("job-1") == "RUNNING"
