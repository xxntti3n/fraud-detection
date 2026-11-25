from fastapi import FastAPI
from sqlalchemy.orm import sessionmaker

from ..config import get_settings
from ..sql_gateway import SqlGateway
from . import alerts, entities, ingest, rules, session, sources


def create_app(
    session_factory: sessionmaker, gateway: SqlGateway | None = None
) -> FastAPI:
    app = FastAPI(title="Fraud Detection Control API")
    app.state.session_factory = session_factory
    app.state.gateway = gateway
    for module in (session, rules, entities, sources, alerts, ingest):
        app.include_router(module.router)
    return app


def app_from_env() -> FastAPI:
    from ..db import session_factory

    settings = get_settings()
    return create_app(
        session_factory(settings.postgres_url),
        SqlGateway(settings.sql_gateway_url, settings.flink_rest_url),
    )


app = app_from_env()
