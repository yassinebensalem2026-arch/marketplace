import logging

from psycopg.rows import dict_row
from psycopg_pool import AsyncConnectionPool

log = logging.getLogger("db")


async def open_pool(dsn: str, min_size: int = 1, max_size: int = 10) -> AsyncConnectionPool:
    """Pool de connexions avec le rôle PostgreSQL propre au service (search_path = son schéma)."""
    pool = AsyncConnectionPool(dsn, min_size=min_size, max_size=max_size, open=False, kwargs={"row_factory": dict_row})
    await pool.open(wait=True, timeout=30)
    return pool
