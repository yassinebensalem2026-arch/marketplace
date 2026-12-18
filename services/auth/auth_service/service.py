"""Logique métier : hachage bcrypt, émission des jetons, comptes de démonstration."""
import asyncio
import logging

import bcrypt

from market_common.config import env

from . import repository as repo
from .settings import BCRYPT_ROUNDS

log = logging.getLogger("auth")


async def hash_password(password: str) -> str:
    return (await asyncio.to_thread(bcrypt.hashpw, password.encode(), bcrypt.gensalt(rounds=BCRYPT_ROUNDS()))).decode()


_DUMMY_HASH = bcrypt.hashpw(b"dummy", bcrypt.gensalt(rounds=4)).decode()


async def verify_password(password: str, password_hash: str | None) -> bool:
    """Comparaison en temps quasi constant, même si l'utilisateur n'existe pas (pas d'énumération de comptes)."""
    ok = await asyncio.to_thread(bcrypt.checkpw, password.encode(), (password_hash or _DUMMY_HASH).encode())
    return ok and password_hash is not None


async def seed_accounts(pool) -> None:
    """Crée les comptes de démonstration à partir du .env (idempotent). Aucun mot de passe dans le dépôt."""
    humans = [("admin@market.test", "admin"), ("catalog@market.test", "catalog_manager"),
              ("analyst@market.test", "analyst"), ("logistics@market.test", "logistics"),
              ("customer@market.test", "customer")]
    services = [("svc:orders-api", "SVC_ORDERS_SECRET"), ("svc:catalog-api", "SVC_CATALOG_SECRET"),
                ("svc:dashboard-api", "SVC_DASHBOARD_SECRET"), ("svc:simulator", "SVC_SIMULATOR_SECRET")]
    demo_password = env("DEMO_USER_PASSWORD", "")
    async with pool.connection() as conn:
        for email, role in humans:
            if demo_password and await repo.get_by_email(conn, email) is None:
                await repo.create_user(conn, email, await hash_password(demo_password), False, [role])
                log.info("seed_user_created", extra={"email": email})
        for client_id, var in services:
            secret = env(var, "")
            if secret and await repo.get_by_email(conn, client_id) is None:
                await repo.create_user(conn, client_id, await hash_password(secret), True, ["service_account"])
                log.info("seed_user_created", extra={"email": client_id})
