"""Aides de test partagées (accès base de test, démarrage d'une application, jetons)."""
import os
from contextlib import asynccontextmanager

HOST = os.environ.get("TEST_PG_HOST", "127.0.0.1")
PASSWORDS = {"auth": "a", "orders": "o", "inventory": "i", "payments": "p", "dashboard": "d", "spark": "s", "lake": "l"}

os.environ.setdefault("JWT_SECRET", "test-secret-test-secret-test-secret-0123")
os.environ.setdefault("SERVICE_NAME", "test-service")
os.environ.setdefault("DEMO_USER_PASSWORD", "demo-pass-123")
os.environ.setdefault("SVC_ORDERS_SECRET", "s-orders")
os.environ.setdefault("SVC_CATALOG_SECRET", "s-catalog")
os.environ.setdefault("SVC_DASHBOARD_SECRET", "s-dashboard")
os.environ.setdefault("SVC_SIMULATOR_SECRET", "s-simulator")
os.environ.setdefault("BCRYPT_ROUNDS", "4")


def dsn(role: str) -> str:
    return f"postgresql://{role}_svc:{PASSWORDS[role]}@{HOST}:5432/market"


@asynccontextmanager
async def running(app, database_url: str | None = None):
    """Démarre l'application (lifespan) avec un DATABASE_URL donné, puis l'arrête proprement."""
    if database_url:
        os.environ["DATABASE_URL"] = database_url
    async with app.router.lifespan_context(app):
        yield app


def make_token(roles, sub="tester@market.test", ttl=600, typ="access"):
    from market_common.security import create_token
    return create_token(sub, list(roles), ttl, typ)


