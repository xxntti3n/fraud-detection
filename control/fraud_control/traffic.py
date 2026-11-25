"""Client cho trang /traffic: Trino REST (Iceberg) + Flink REST (job).

Không tự đọc storage hay tự đo luồng: Trino và Flink đã có REST API.
Backlog Fluss KHÔNG có ở đây — chưa xác minh API metrics của Fluss trong session
này (Ruling Task 9), nên endpoint trả `backlog: null` thay vì bịa số.
"""

import httpx


class TrafficUnavailable(Exception):
    """Trino/Flink không trả lời — endpoint đổi thành 503 với thông điệp gốc."""


class TrinoClient:
    """`POST /v1/statement` rồi đi theo `nextUri` tới hết (giao thức Trino)."""

    def __init__(self, url: str, timeout: float = 30.0, client: httpx.Client | None = None):
        self.url = url.rstrip("/")
        self.client = client or httpx.Client(timeout=timeout)

    def query(self, sql: str, user: str = "fraud-control") -> list[list]:
        rows: list[list] = []
        try:
            response = self.client.post(
                f"{self.url}/v1/statement",
                content=sql.encode(),
                headers={"X-Trino-User": user, "Content-Type": "text/plain"},
            )
            while True:
                response.raise_for_status()
                body = response.json()
                error = body.get("error")
                if error:
                    raise TrafficUnavailable(f"Trino: {error.get('message', error)}")
                rows.extend(body.get("data") or [])
                next_uri = body.get("nextUri")
                if not next_uri:
                    return rows
                response = self.client.get(next_uri)
        except (httpx.HTTPError, ValueError) as exc:
            raise TrafficUnavailable(f"Trino: {exc}") from exc

class FlinkClient:
    def __init__(self, url: str, timeout: float = 10.0, client: httpx.Client | None = None):
        self.url = url.rstrip("/")
        self.client = client or httpx.Client(timeout=timeout)

    def overview(self) -> list[dict]:
        try:
            response = self.client.get(f"{self.url}/jobs/overview")
            response.raise_for_status()
            body = response.json()
        except (httpx.HTTPError, ValueError) as exc:
            raise TrafficUnavailable(f"Flink: {exc}") from exc
        return [
            {"id": job.get("jid"), "name": job.get("name"), "state": job.get("state")}
            for job in body.get("jobs", [])
        ]
