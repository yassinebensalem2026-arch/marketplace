import random

import httpx
import pytest
from httpx import ASGITransport

from testsupport import dsn, running

from payments_service.main import CHAOS, app


@pytest.fixture
async def client():
    async with running(app, dsn("payments")):
        async with httpx.AsyncClient(transport=ASGITransport(app=app), base_url="http://payments") as c:
            yield c
    CHAOS.update(latency_ms=0, error_rate=0.0)


def oid():
    return random.randint(10**9, 10**10)


async def test_approves_under_limit_and_refuses_over_200_eur(client, bearer):
    h = bearer("service_account")
    ok = await client.post("/v1/payments", headers=h, json={"order_id": oid(), "amount_cents": 20000})
    ko = await client.post("/v1/payments", headers=h, json={"order_id": oid(), "amount_cents": 20001})
    assert ok.status_code == 201 and ok.json()["status"] == "approved"
    assert ko.status_code == 201 and ko.json()["status"] == "refused" and ko.json()["reason"] == "amount_exceeds_limit"


async def test_idempotent_per_order(client, bearer):
    h, order = bearer("service_account"), oid()
    a = await client.post("/v1/payments", headers=h, json={"order_id": order, "amount_cents": 5000})
    b = await client.post("/v1/payments", headers=h, json={"order_id": order, "amount_cents": 5000})
    assert a.status_code == 201 and b.status_code == 200
    assert a.json()["payment_id"] == b.json()["payment_id"] and b.json()["duplicate"] is True


async def test_rbac_and_validation(client, bearer):
    body = {"order_id": oid(), "amount_cents": 100}
    assert (await client.post("/v1/payments", json=body)).status_code == 401
    assert (await client.post("/v1/payments", headers=bearer("analyst"), json=body)).status_code == 403
    assert (await client.post("/v1/payments", headers=bearer("service_account"), json={"order_id": 1, "amount_cents": 0})).status_code == 422
    assert (await client.get("/v1/payments/chaos/config", headers=bearer("service_account"))).status_code == 403


async def test_chaos_injects_errors(client, bearer):
    r = await client.post("/v1/payments/chaos/config", headers=bearer("admin"), json={"latency_ms": 0, "error_rate": 1.0})
    assert r.status_code == 200
    bad = await client.post("/v1/payments", headers=bearer("service_account"), json={"order_id": oid(), "amount_cents": 100})
    assert bad.status_code == 503 and bad.json()["code"] == "chaos_injected"


async def test_chaos_expires_by_itself(client, bearer):
    from payments_service import main as pm
    r = await client.post("/v1/payments/chaos/config", headers=bearer("admin"), json={"error_rate": 1.0, "duration_s": 60})
    assert r.status_code == 200 and 0 < r.json()["expires_in_s"] <= 60
    pm.CHAOS_UNTIL["t"] = 0.0                       # on simule le passage du temps : la panne est terminée
    ok = await client.post("/v1/payments", headers=bearer("service_account"), json={"order_id": oid(), "amount_cents": 100})
    assert ok.status_code == 201
    assert (await client.get("/v1/payments/chaos/config", headers=bearer("admin"))).json()["error_rate"] == 0.0
