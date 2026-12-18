import asyncio
import logging

from market_common.app import create_app
from market_common.db import open_pool
from market_common.outbox import KafkaSender, OutboxRelay

from . import repository as repo
from . import service
from .clients import build_clients
from .routers import router
from .settings import DATABASE_URL, FULFILMENT_ENABLED, KAFKA_BOOTSTRAP, SERVICE

log = logging.getLogger("orders")


async def _loop(name, interval, fn):
    while True:
        try:
            await fn()
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            log.error("background_task_failed", extra={"task": name, "error": str(exc)})
        await asyncio.sleep(interval)


async def startup(app):
    app.state.pool = await open_pool(DATABASE_URL())
    app.state.clients = build_clients()
    async with app.state.pool.connection() as conn:
        await conn.execute("SELECT orders.ensure_partitions(1, 3)")       # partitions mensuelles toujours présentes
    app.state.tasks = []

    async def maintain_partitions():
        async with app.state.pool.connection() as conn:
            await conn.execute("SELECT orders.ensure_partitions(1, 3)")

    async def recover():
        await service.recover_stuck_orders(app)

    async def fulfil():
        async with app.state.pool.connection() as conn:
            await repo.advance_fulfilment(conn, "paid", "preparing", 20)
            await repo.advance_fulfilment(conn, "preparing", "delivered", 40)

    tasks = [_loop("partitions", 3600, maintain_partitions), _loop("recovery", 30, recover)]
    if FULFILMENT_ENABLED():
        tasks.append(_loop("fulfilment", 10, fulfil))
    if KAFKA_BOOTSTRAP():
        tasks.append(OutboxRelay(app.state.pool, "orders", KafkaSender(KAFKA_BOOTSTRAP(), SERVICE), SERVICE).run())
    app.state.tasks = [asyncio.create_task(t) for t in tasks]


async def shutdown(app):
    for t in app.state.tasks:
        t.cancel()
    for c in app.state.clients.values():
        await c.aclose()
    await app.state.pool.close()


async def readiness(app):
    async with app.state.pool.connection() as conn:
        await conn.execute("SELECT 1")


app = create_app(SERVICE, "Market — Orders API", startup, shutdown, readiness)
app.include_router(router)
