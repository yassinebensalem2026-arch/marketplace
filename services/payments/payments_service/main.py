"""Service Paiement : décide d'un encaissement. Règle de l'exemple Market : refus au-dessus de 200 EUR.

Idempotent par order_id (contrainte UNIQUE) : rejouer la même demande renvoie le même résultat, sans double débit.
Un « chaos » (latence / erreurs injectées, réservé à admin) permet de démontrer circuit breaker et alertes de dégradation.
"""
import asyncio
import logging
import random
import time

from fastapi import Request
from fastapi.responses import JSONResponse
from prometheus_client import Counter
from pydantic import BaseModel, Field

from market_common.app import ApiError, create_app
from market_common.config import env, env_int
from market_common.db import open_pool
from market_common.security import require_roles

SERVICE = "payments-service"
log = logging.getLogger("payments")
PAYMENTS = Counter("payments_total", "Paiements traités", ["status"])
CHAOS = {"latency_ms": 0, "error_rate": 0.0}
CHAOS_UNTIL = {"t": 0.0}          # fin de la panne simulée (horloge monotone) : elle se coupe toute seule, on ne l'oublie plus


def _chaos_active() -> bool:
    if (CHAOS["latency_ms"] or CHAOS["error_rate"]) and time.monotonic() >= CHAOS_UNTIL["t"]:
        CHAOS.update(latency_ms=0, error_rate=0.0)
        log.warning("chaos_expired")
    return bool(CHAOS["latency_ms"] or CHAOS["error_rate"])


def _chaos_view() -> "ChaosConfig":
    left = max(0, int(CHAOS_UNTIL["t"] - time.monotonic())) if _chaos_active() else 0
    return ChaosConfig(**CHAOS, expires_in_s=left)


class PaymentRequest(BaseModel):
    order_id: int = Field(ge=1)
    amount_cents: int = Field(gt=0, le=100_000_000)


class PaymentOut(BaseModel):
    payment_id: int
    order_id: int
    amount_cents: int
    status: str
    reason: str | None = None
    duplicate: bool = False


class ChaosConfig(BaseModel):
    latency_ms: int = Field(default=0, ge=0, le=10_000)
    error_rate: float = Field(default=0.0, ge=0.0, le=1.0)
    duration_s: int = Field(default=300, ge=1, le=3600, description="durée de la panne simulée avant retour automatique à la normale")
    expires_in_s: int = Field(default=0, description="(réponse) secondes restantes avant la fin de la panne simulée")


async def startup(app):
    app.state.pool = await open_pool(env("DATABASE_URL", required=True))


async def shutdown(app):
    await app.state.pool.close()


async def readiness(app):
    async with app.state.pool.connection() as conn:
        await conn.execute("SELECT 1")


app = create_app(SERVICE, "Market — Payments API", startup, shutdown, readiness)


def _limit() -> int:
    return env_int("PAYMENT_LIMIT_CENTS", 20000)


@app.post("/v1/payments", response_model=PaymentOut, status_code=201, tags=["payments"])
async def pay(body: PaymentRequest, request: Request, _=require_roles("service_account", "admin")):
    _chaos_active()
    if CHAOS["latency_ms"]:
        await asyncio.sleep(CHAOS["latency_ms"] / 1000)
    if CHAOS["error_rate"] and random.random() < CHAOS["error_rate"]:
        raise ApiError(503, "chaos_injected", "Erreur injectée (démonstration de panne)")
    approved = body.amount_cents <= _limit()
    status, reason = ("approved", None) if approved else ("refused", "amount_exceeds_limit")
    async with request.app.state.pool.connection() as conn:
        async with conn.transaction():
            cur = await conn.execute(
                "INSERT INTO payments.payments (order_id, amount_cents, status, reason) VALUES (%s, %s, %s, %s) "
                "ON CONFLICT (order_id) DO NOTHING RETURNING id", (body.order_id, body.amount_cents, status, reason))
            inserted = await cur.fetchone()
            cur = await conn.execute("SELECT id, order_id, amount_cents, status, reason FROM payments.payments WHERE order_id = %s", (body.order_id,))
            row = await cur.fetchone()
    PAYMENTS.labels(row["status"]).inc() if inserted else None
    out = PaymentOut(payment_id=row["id"], order_id=row["order_id"], amount_cents=row["amount_cents"], status=row["status"],
                     reason=row["reason"], duplicate=inserted is None)
    log.info("payment_processed", extra={"order_id": body.order_id, "status": row["status"], "duplicate": inserted is None})
    return JSONResponse(out.model_dump(), status_code=201 if inserted else 200)


@app.get("/v1/payments/{order_id}", response_model=PaymentOut, tags=["payments"])
async def get_payment(order_id: int, request: Request, _=require_roles("service_account", "admin")):
    async with request.app.state.pool.connection() as conn:
        cur = await conn.execute("SELECT id, order_id, amount_cents, status, reason FROM payments.payments WHERE order_id = %s", (order_id,))
        row = await cur.fetchone()
    if not row:
        raise ApiError(404, "payment_not_found", "Aucun paiement pour cette commande")
    return PaymentOut(payment_id=row["id"], order_id=row["order_id"], amount_cents=row["amount_cents"], status=row["status"], reason=row["reason"])


@app.get("/v1/payments/chaos/config", response_model=ChaosConfig, tags=["chaos"])
async def get_chaos(_=require_roles("admin")):
    return _chaos_view()


@app.post("/v1/payments/chaos/config", response_model=ChaosConfig, tags=["chaos"])
async def set_chaos(body: ChaosConfig, principal=require_roles("admin")):
    CHAOS.update(latency_ms=body.latency_ms, error_rate=body.error_rate)
    CHAOS_UNTIL["t"] = time.monotonic() + body.duration_s
    log.warning("chaos_configured", extra={"user": principal.sub, **CHAOS, "duration_s": body.duration_s})
    return _chaos_view()
