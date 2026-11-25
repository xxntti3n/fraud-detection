"""Fixture cho E2E: control API thật của compose (Task 10).

Chạy được từ repo root: `uv run --no-project --with pytest pytest tests/e2e -q`.
Không có compose (không mở được `FRAUD_API_URL`) hoặc thiếu tài khoản admin thì
test integration tự skip — `make test` không cần Docker.
"""

import json
import os
import sys
import urllib.error
import urllib.request
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

BASE_URL = os.environ.get("FRAUD_API_URL", "http://localhost:8000")
ADMIN_EMAIL = os.environ.get("FRAUD_ADMIN_EMAIL")
ADMIN_PASSWORD = os.environ.get("FRAUD_ADMIN_PASSWORD")
SOURCE_NAME = "e2e-webhook"
ENTITY_NAME = "driver"


def pytest_configure(config):
    config.addinivalue_line(
        "markers", "integration: cần compose của deploy/ (Task 10 mới có)"
    )


class Api:
    """Client tối thiểu bằng stdlib (env test không cài httpx)."""

    def __init__(self, base_url: str) -> None:
        self.base_url = base_url.rstrip("/")
        self.token: str | None = None

    def call(self, method: str, path: str, payload: dict | None = None) -> tuple[int, dict]:
        headers = {"Content-Type": "application/json"}
        if self.token:
            headers["Authorization"] = f"Bearer {self.token}"
        data = json.dumps(payload).encode() if payload is not None else None
        request = urllib.request.Request(
            self.base_url + path, data=data, headers=headers, method=method
        )
        try:
            with urllib.request.urlopen(request, timeout=30) as response:
                return response.status, json.load(response)
        except urllib.error.HTTPError as exc:
            body = exc.read()
            try:
                return exc.code, json.loads(body or b"{}")
            except json.JSONDecodeError:
                return exc.code, {"detail": body.decode(errors="replace")}

    def login(self, email: str, password: str) -> None:
        status, body = self.call("POST", "/api/auth/login", {"email": email, "password": password})
        if status != 200:
            raise RuntimeError(f"đăng nhập thất bại ({status}): {body}")
        self.token = body["token"]

    def ingest_url(self, source_name: str = SOURCE_NAME) -> str:
        return f"{self.base_url}/api/ingest/{source_name}"


@pytest.fixture(scope="session")
def api() -> Api:
    client = Api(BASE_URL)
    status, _ = client.call("GET", "/openapi.json")
    if status != 200:
        pytest.skip(f"control API không chạy ở {BASE_URL} (compose của Task 10)")
    if not ADMIN_EMAIL or not ADMIN_PASSWORD:
        pytest.skip("cần FRAUD_ADMIN_EMAIL + FRAUD_ADMIN_PASSWORD của compose")
    client.login(ADMIN_EMAIL, ADMIN_PASSWORD)
    return client


@pytest.fixture(scope="session")
def published_rules(api: Api) -> list[str]:
    """Entity type + source webhook + hai rule mẫu, đã publish. Trả id các rule."""
    status, entities = api.call("GET", "/api/entities")
    if status != 200:
        raise RuntimeError(f"GET /api/entities → {status}: {entities}")
    if not any(entity["name"] == ENTITY_NAME for entity in entities):
        status, body = api.call(
            "POST",
            "/api/entities",
            {
                "name": ENTITY_NAME,
                "schema": {
                    "properties": {
                        "entity_id": {"type": "string"},
                        "event_id": {"type": "string"},
                        "event_type": {"type": "string"},
                        "amount": {"type": "number"},
                    }
                },
            },
        )
        if status not in (201, 409):
            raise RuntimeError(f"tạo entity type → {status}: {body}")

    status, body = api.call(
        "POST",
        "/api/sources",
        {"name": SOURCE_NAME, "kind": "webhook", "entity_type": ENTITY_NAME, "config": {}},
    )
    if status not in (201, 409):
        raise RuntimeError(f"tạo source → {status}: {body}")

    status, existing = api.call("GET", "/api/rules")
    if status != 200:
        raise RuntimeError(f"GET /api/rules → {status}: {existing}")
    by_name = {rule["name"]: rule["id"] for rule in existing}

    forms = [
        # burst: >= 3 giao dịch > 20tr trong cửa sổ 10' (pattern burst của generator)
        {
            "rule_name": "e2e-burst",
            "window": {"type": "sliding", "size": "10m"},
            "all": [{"field": "amount", "op": "gt", "value": 20000000}],
            "aggregate": {"count": {"gte": 3}},
        },
        # một giao dịch lớn: phủ amount_spike và new_device (xem Ruling Task 8)
        {
            "rule_name": "e2e-large-amount",
            "window": {"type": "sliding", "size": "10m"},
            "all": [{"field": "amount", "op": "gt", "value": 20000000}],
            "aggregate": {"count": {"gte": 1}},
        },
    ]
    rule_ids: list[str] = []
    for form in forms:
        rule_id = by_name.get(form["rule_name"])
        if rule_id is None:
            status, created = api.call(
                "POST",
                "/api/rules",
                {
                    **form,
                    "entity": ENTITY_NAME,
                    "severity": "high",
                    "route": "queue",
                },
            )
            if status != 201:
                raise RuntimeError(f"tạo rule {form['rule_name']} → {status}: {created}")
            rule_id = created["id"]
        status, body = api.call("POST", f"/api/rules/{rule_id}/publish")
        if status != 200:
            raise RuntimeError(f"publish {form['rule_name']} → {status}: {body}")
        rule_ids.append(rule_id)
    return rule_ids
