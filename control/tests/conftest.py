import uuid
from datetime import datetime

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import text
from testcontainers.community.postgres import PostgresContainer

from fraud_control.db import Base, session_factory


@pytest.fixture(scope="session")
def postgres_url():
    with PostgresContainer("postgres:17-alpine") as pg:
        url = pg.get_connection_url().replace("postgresql+psycopg2", "postgresql+psycopg")
        cfg = Config("alembic.ini")
        cfg.set_main_option("sqlalchemy.url", url)
        command.upgrade(cfg, "head")
        yield url


@pytest.fixture()
def session(postgres_url):
    factory = session_factory(postgres_url)
    s = factory()
    try:
        yield s
    finally:
        s.rollback()
        tables = ", ".join(t.name for t in Base.metadata.sorted_tables)
        s.execute(text(f"TRUNCATE {tables} CASCADE"))
        s.commit()
        s.close()


@pytest.fixture()
def entity_type(session):
    from fraud_control.models import EntityType

    et = EntityType(
        id=uuid.uuid4(),
        name="driver",
        schema_json={
            "properties": {
                "entity_id": {"type": "string"},
                "event_id": {"type": "string"},
                "event_type": {"type": "string"},
                "amount": {"type": "number"},
                "driver_id": {"type": "string"},
            }
        },
    )
    session.add(et)
    session.commit()
    return et


@pytest.fixture()
def rule(session, entity_type):
    from fraud_control.models import Rule

    r = Rule(
        id=uuid.uuid4(),
        name="3 lần/phút",
        entity_type_id=entity_type.id,
        form_json={},
        sql_text="SELECT 1",
        mode="shadow",
        severity="high",
        route="queue",
        enabled=True,
        current_version=1,
        created_at=datetime.now(),
        updated_at=datetime.now(),
    )
    session.add(r)
    session.commit()
    return r


TEST_JWT_SECRET = "test-secret-do-not-ship-0123456789abcdef"


class FakeGateway:
    """Thay SqlGateway: ghi lại lời gọi, không nói chuyện với Flink."""

    def __init__(self) -> None:
        self.explained: list[list[str]] = []
        self.jobs: list[str] = []
        self.cancelled: list[str] = []
        self.explain_error: Exception | None = None
        self._counter = 0

    def explain(self, statements: list[str]) -> None:
        if self.explain_error is not None:
            raise self.explain_error
        self.explained.append(list(statements))

    def submit(self, statements: list[str], name: str) -> str:
        self._counter += 1
        job_id = f"job-{self._counter}"
        self.jobs.append(job_id)
        return job_id

    def cancel(self, job_id: str) -> None:
        self.cancelled.append(job_id)

    def status(self, job_id: str) -> str:
        return "CANCELED" if job_id in self.cancelled else "RUNNING"


class FakeTrino:
    """Thay TrinoClient: trả dữ liệu theo loại câu, hoặc ném lỗi đã đặt trước."""

    def __init__(self) -> None:
        self.event_rows: list[list] = []
        self.hit_rows: list[list] = []
        self.error: Exception | None = None
        self.queries: list[str] = []

    def query(self, sql: str) -> list[list]:
        self.queries.append(sql)
        if self.error is not None:
            raise self.error
        return self.hit_rows if "rule_hits" in sql else self.event_rows


class FakeFlink:
    """Thay FlinkClient: trả danh sách job đã đặt trước."""

    def __init__(self) -> None:
        self.rows: list[dict] = []
        self.error: Exception | None = None

    def overview(self) -> list[dict]:
        if self.error is not None:
            raise self.error
        return self.rows


@pytest.fixture()
def fake_gateway():
    return FakeGateway()


@pytest.fixture()
def fake_trino():
    return FakeTrino()


@pytest.fixture()
def fake_flink():
    return FakeFlink()


@pytest.fixture()
def client(postgres_url, fake_gateway, fake_trino, fake_flink, entity_type, monkeypatch):
    from fastapi.testclient import TestClient

    from fraud_control.api.main import create_app
    from fraud_control.auth import create_token, hash_password
    from fraud_control.db import session_factory
    from fraud_control.models import User

    monkeypatch.setenv("JWT_SECRET", TEST_JWT_SECRET)
    factory = session_factory(postgres_url)
    with factory() as s:
        user = User(
            id=uuid.uuid4(),
            email="admin@example.com",
            password_hash=hash_password("pw"),
            role="admin",
        )
        s.add(user)
        s.commit()
        token = create_token(str(user.id), "admin")

    app = create_app(factory, fake_gateway, trino=fake_trino, flink=fake_flink)
    with TestClient(app) as test_client:
        test_client.headers["Authorization"] = f"Bearer {token}"
        yield test_client
