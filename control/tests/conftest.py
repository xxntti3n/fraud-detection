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

    et = EntityType(id=uuid.uuid4(), name="driver", schema_json={"id": "string"})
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
