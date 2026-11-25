import uuid

from fraud_control.auth import create_token, hash_password
from fraud_control.models import User

ENTITY = {"name": "driver", "schema": {"properties": {"entity_id": {"type": "string"}}}}


def test_login_returns_a_token_for_a_seeded_user(client):
    res = client.post(
        "/api/auth/login", json={"email": "admin@example.com", "password": "pw"}
    )
    assert res.status_code == 200
    assert res.json()["role"] == "admin" and res.json()["token"]


def test_wrong_password_is_401(client):
    res = client.post(
        "/api/auth/login", json={"email": "admin@example.com", "password": "khong-phai"}
    )
    assert res.status_code == 401


def test_missing_token_is_401(client):
    res = client.get("/api/rules", headers={"Authorization": ""})
    assert res.status_code == 401


def test_analyst_cannot_declare_entities(client, session):
    user = User(
        id=uuid.uuid4(),
        email="analyst@example.com",
        password_hash=hash_password("pw"),
        role="analyst",
    )
    session.add(user)
    session.commit()
    token = create_token(str(user.id), "analyst")

    res = client.post(
        "/api/entities", json=ENTITY, headers={"Authorization": f"Bearer {token}"}
    )
    assert res.status_code == 403
