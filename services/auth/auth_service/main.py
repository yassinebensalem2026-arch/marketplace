from market_common.app import create_app
from market_common.db import open_pool

from . import service
from .routers import router
from .settings import DATABASE_URL, SERVICE


async def startup(app):
    app.state.pool = await open_pool(DATABASE_URL())
    await service.seed_accounts(app.state.pool)


async def shutdown(app):
    await app.state.pool.close()


async def readiness(app):
    async with app.state.pool.connection() as conn:
        await conn.execute("SELECT 1")


app = create_app(SERVICE, "Market — Auth API", startup, shutdown, readiness)
app.include_router(router)
