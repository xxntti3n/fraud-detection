from collections.abc import Callable, Iterator

import jwt
from fastapi import Depends, Header, HTTPException, Request
from sqlalchemy.orm import Session

from ..auth import decode_token
from ..sql_gateway import SqlGateway
from ..traffic import FlinkClient, TrinoClient


def get_session(request: Request) -> Iterator[Session]:
    session = request.app.state.session_factory()
    try:
        yield session
    finally:
        session.close()


def get_gateway(request: Request) -> SqlGateway:
    return request.app.state.gateway


def get_trino(request: Request) -> TrinoClient:
    return request.app.state.trino


def get_flink(request: Request) -> FlinkClient:
    return request.app.state.flink


def require_user(authorization: str = Header(default="")) -> dict:
    scheme, _, token = authorization.partition(" ")
    if scheme.lower() != "bearer" or not token:
        raise HTTPException(401, "thiếu Bearer token")
    try:
        return decode_token(token)
    except jwt.PyJWTError as exc:
        raise HTTPException(401, "token không hợp lệ hoặc đã hết hạn") from exc


def require_role(*roles: str) -> Callable[..., dict]:
    """Chỉ vai nằm trong `roles` được đi qua (spec §2: analyst/operator/admin)."""

    def dependency(claims: dict = Depends(require_user)) -> dict:
        if claims.get("role") not in roles:
            raise HTTPException(403, f"vai {claims.get('role')!r} không đủ quyền")
        return claims

    return dependency
