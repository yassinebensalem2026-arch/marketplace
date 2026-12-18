import httpx
import pytest
from httpx import ASGITransport

from testsupport import dsn, make_token, running

from auth_service.main import app


@pytest.fixture
async def client():
    async with running(app, dsn("auth")):
        async with httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://auth") as c:
            yield c


async def login(client, email="admin@market.test", password="demo-pass-123"):
    return await client.post("/v1/auth/login", json={"email": email, "password": password})


async def test_login_returns_jwt_with_roles(client):
    r = await login(client)
    assert r.status_code == 200
    body = r.json()
    assert body["roles"] == ["admin"] and body["expires_in"] == 900 and body["refresh_token"]
    me = await client.get("/v1/auth/me", headers={"Authorization": f"Bearer {body['access_token']}"})
    assert me.json() == {"sub": "admin@market.test", "roles": ["admin"]}


async def test_wrong_password_and_unknown_user_are_both_401(client):
    assert (await login(client, password="nope")).status_code == 401
    assert (await login(client, email="ghost@market.test")).status_code == 401


async def test_service_account_cannot_login_but_gets_service_token(client):
    assert (await login(client, "svc:orders-api", "s-orders")).status_code == 403
    r = await client.post("/v1/auth/service-token", json={"client_id": "svc:orders-api", "client_secret": "s-orders"})
    assert r.status_code == 200 and r.json()["roles"] == ["service_account"] and r.json()["expires_in"] == 300
    bad = await client.post("/v1/auth/service-token", json={"client_id": "svc:orders-api", "client_secret": "x"})
    assert bad.status_code == 401
    human = await client.post("/v1/auth/service-token", json={"client_id": "admin@market.test", "client_secret": "demo-pass-123"})
    assert human.status_code == 401        # un compte humain ne peut pas obtenir un jeton de service


async def test_verify_for_gateway_401_without_or_with_expired_token(client):
    assert (await client.get("/v1/auth/verify")).status_code == 401
    expired = {"Authorization": f"Bearer {make_token(['admin'], ttl=-5)}"}
    assert (await client.get("/v1/auth/verify", headers=expired)).status_code == 401
    forged = {"Authorization": "Bearer " + make_token(["admin"])[:-3] + "abc"}
    assert (await client.get("/v1/auth/verify", headers=forged)).status_code == 401
    ok = await client.get("/v1/auth/verify", headers={"Authorization": f"Bearer {make_token(['analyst'], sub='a@x')}"})
    assert ok.status_code == 204 and ok.headers["x-user-id"] == "a@x" and ok.headers["x-user-roles"] == "analyst"


async def test_refresh_token_cannot_be_used_as_access_token(client):
    tokens = (await login(client)).json()
    r = await client.get("/v1/auth/me", headers={"Authorization": f"Bearer {tokens['refresh_token']}"})
    assert r.status_code == 401
    new = await client.post("/v1/auth/refresh", json={"refresh_token": tokens["refresh_token"]})
    assert new.status_code == 200 and new.json()["access_token"]


async def test_rbac_admin_endpoints(client, bearer):
    assert (await client.get("/v1/admin/users", headers=bearer("analyst"))).status_code == 403
    assert (await client.get("/v1/admin/users")).status_code == 401
    r = await client.get("/v1/admin/users", headers=bearer("admin"))
    assert r.status_code == 200 and {"admin@market.test", "svc:orders-api"} <= {u["email"] for u in r.json()}


async def test_admin_creates_user_and_assigns_role(client, bearer):
    h = bearer("admin")
    created = await client.post("/v1/admin/users", headers=h, json={"email": "new@market.test", "password": "longenough1", "roles": ["analyst"]})
    assert created.status_code in (201, 409)
    users = (await client.get("/v1/admin/users", headers=h)).json()
    uid = next(u["id"] for u in users if u["email"] == "new@market.test")
    r = await client.post("/v1/admin/roles", headers=h, json={"user_id": uid, "role": "logistics"})
    assert r.status_code == 200 and set(r.json()["roles"]) >= {"analyst", "logistics"}
    assert (await client.post("/v1/admin/roles", headers=h, json={"user_id": uid, "role": "root"})).status_code == 422
    assert (await client.post("/v1/admin/roles", headers=h, json={"user_id": 999999, "role": "admin"})).status_code == 404
    # un analyste ne peut pas s'attribuer un rôle : 403
    assert (await client.post("/v1/admin/roles", headers=bearer("analyst"), json={"user_id": uid, "role": "admin"})).status_code == 403
