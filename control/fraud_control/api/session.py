from fastapi import APIRouter, Body, Depends, HTTPException
from sqlalchemy import select
from sqlalchemy.orm import Session

from ..auth import create_token, verify_password
from ..models import User
from .deps import get_session, require_user

router = APIRouter(prefix="/api/auth", tags=["auth"])


@router.post("/login")
def login(
    payload: dict = Body(...), session: Session = Depends(get_session)
) -> dict:
    user = session.scalar(select(User).where(User.email == str(payload.get("email", ""))))
    if user is None or not verify_password(str(payload.get("password", "")), user.password_hash):
        raise HTTPException(401, "email hoặc mật khẩu sai")
    return {
        "token": create_token(str(user.id), user.role),
        "email": user.email,
        "role": user.role,
    }


@router.get("/me")
def me(claims: dict = Depends(require_user)) -> dict:
    return claims
