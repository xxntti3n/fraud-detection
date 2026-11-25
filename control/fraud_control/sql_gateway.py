"""Client REST của Flink SQL Gateway (submit/EXPLAIN) + JobManager (cancel/status).

Gateway đã xác minh ở Task 0: `POST /v1/sessions`, `POST /v1/sessions/{sid}/statements`,
`GET /v1/sessions/{sid}/operations/{oid}/result/0` (poll tới PAYLOAD/EOS), và gateway
KHÔNG có endpoint huỷ job — huỷ phải qua `PATCH /jobs/{id}?mode=cancel` của JobManager.
"""

import time
from dataclasses import dataclass, field

import httpx


class SqlError(Exception):
    """Flink từ chối câu SQL (syntax/semantic/runtime)."""


def is_insert(statement: str) -> bool:
    head = statement.lstrip().upper()
    return head.startswith(("INSERT", "EXECUTE STATEMENT SET"))


def statement_set(inserts: list[str]) -> str:
    """Gộp nhiều INSERT thành một job để mỗi rule chỉ giữ đúng một job id."""
    body = "\n".join(f"{s.strip().rstrip(';')};" for s in inserts)
    return f"EXECUTE STATEMENT SET BEGIN\n{body}\nEND"


@dataclass
class SqlGateway:
    gateway_url: str
    flink_rest_url: str
    timeout: float = 30.0
    poll_interval: float = 0.5
    max_polls: int = 120
    client: httpx.Client | None = field(default=None)

    def __post_init__(self) -> None:
        if self.client is None:
            self.client = httpx.Client(
                base_url=self.gateway_url.rstrip("/"), timeout=self.timeout
            )

    # -- public ---------------------------------------------------------------

    def explain(self, statements: list[str]) -> None:
        """EXPLAIN từng câu trong một session (DDL có hiệu lực cho câu sau)."""
        sid = self._open_session({})
        for statement in statements:
            self._read(sid, self._execute(sid, f"EXPLAIN {statement}"))

    def submit(self, statements: list[str], name: str) -> str:
        setup = [s for s in statements if not is_insert(s)]
        inserts = [s for s in statements if is_insert(s)]
        if not inserts:
            raise SqlError("không có câu INSERT nào để submit")
        sid = self._open_session({"execution.target": "remote", "pipeline.name": name})
        for statement in setup:
            self._read(sid, self._execute(sid, statement))
        job_statement = inserts[0] if len(inserts) == 1 else statement_set(inserts)
        return self._job_id(self._read(sid, self._execute(sid, job_statement)))

    def cancel(self, job_id: str) -> None:
        url = f"{self.flink_rest_url.rstrip('/')}/jobs/{job_id}"
        resp = self.client.patch(url, params={"mode": "cancel"})
        if resp.status_code >= 400:
            raise SqlError(self._error_message(resp))

    def status(self, job_id: str) -> str:
        url = f"{self.flink_rest_url.rstrip('/')}/jobs/{job_id}"
        resp = self.client.get(url)
        if resp.status_code >= 400:
            raise SqlError(self._error_message(resp))
        return resp.json().get("state", "UNKNOWN")

    # -- internals ------------------------------------------------------------

    def _open_session(self, properties: dict) -> str:
        body = self._call("POST", "/v1/sessions", json={"properties": properties})
        return body["sessionHandle"]

    def _execute(self, session: str, statement: str) -> str:
        body = self._call(
            "POST", f"/v1/sessions/{session}/statements", json={"statement": statement}
        )
        return body["operationHandle"]

    def _read(self, session: str, operation: str) -> dict | None:
        """Poll result/0 tới PAYLOAD hoặc EOS. Flink 2.3 trả NOT_READY khi job chưa khởi động."""
        url = f"/v1/sessions/{session}/operations/{operation}/result/0"
        for _ in range(self.max_polls):
            body = self._call("GET", url)
            if body.get("errors"):
                raise SqlError(self._messages(body))
            result_type = body.get("resultType")
            if result_type == "PAYLOAD":
                return body
            if result_type == "EOS":
                return None
            time.sleep(self.poll_interval)
        raise SqlError(f"gateway không trả kết quả sau {self.max_polls} lần poll")

    def _job_id(self, payload: dict | None) -> str:
        rows = ((payload or {}).get("results") or {}).get("data") or []
        for row in rows:
            if row.get("kind") == "INSERT" and row.get("fields"):
                return row["fields"][0]
        raise SqlError(f"gateway không trả job id: {payload}")

    def _call(self, method: str, url: str, **kwargs) -> dict:
        resp = self.client.request(method, url, **kwargs)
        if resp.status_code >= 400:
            raise SqlError(self._error_message(resp))
        return resp.json() if resp.content else {}

    def _error_message(self, resp: httpx.Response) -> str:
        try:
            return self._messages(resp.json()) or resp.text[:500]
        except ValueError:
            return resp.text[:500]

    @staticmethod
    def _messages(body: dict) -> str:
        errors = body.get("errors") or []
        messages = [e.get("message", "") for e in errors if isinstance(e, dict)]
        if not messages and body.get("message"):
            messages = [body["message"]]
        return "; ".join(m for m in messages if m)
