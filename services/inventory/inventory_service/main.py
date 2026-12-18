import asyncio
import logging

from market_common.app import create_app
from market_common.db import open_pool
from market_common.outbox import KafkaSender, OutboxRelay

from .routers import router
from .settings import DATABASE_URL, KAFKA_BOOTSTRAP, SERVICE

log = logging.getLogger("inventory")


async def startup(app):
    app.state.pool = await open_pool(DATABASE_URL())
    app.state.relay_task = None
    if KAFKA_BOOTSTRAP():
        relay = OutboxRelay(app.state.pool, "inventory", KafkaSender(KAFKA_BOOTSTRAP(), SERVICE), SERVICE)
        app.state.relay_task = asyncio.create_task(relay.run())


async def shutdown(app):
    if app.state.relay_task:
        app.state.relay_task.cancel()
    await app.state.pool.close()


async def readiness(app):
    async with app.state.pool.connection() as conn:
        await conn.execute("SELECT 1")


app = create_app(SERVICE, "Market — Inventory API", startup, shutdown, readiness)
app.include_router(router)
