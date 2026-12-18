"""Accès SQL du schéma auth (le seul que ce service peut lire)."""
_USER = """
SELECT u.id, u.email, u.password_hash, u.is_service, u.active,
       COALESCE(array_agg(ur.role ORDER BY ur.role) FILTER (WHERE ur.role IS NOT NULL), '{}') AS roles
FROM auth.users u LEFT JOIN auth.user_roles ur ON ur.user_id = u.id
"""


async def get_by_email(conn, email: str):
    cur = await conn.execute(_USER + " WHERE u.email = %s GROUP BY u.id", (email,))
    return await cur.fetchone()


async def list_users(conn):
    cur = await conn.execute(_USER + " GROUP BY u.id ORDER BY u.id")
    return await cur.fetchall()


async def create_user(conn, email: str, password_hash: str, is_service: bool, roles: list[str]) -> int:
    cur = await conn.execute(
        "INSERT INTO auth.users (email, password_hash, is_service) VALUES (%s, %s, %s) RETURNING id",
        (email, password_hash, is_service))
    user_id = (await cur.fetchone())["id"]
    for role in roles:
        await conn.execute("INSERT INTO auth.user_roles (user_id, role) VALUES (%s, %s)", (user_id, role))
    return user_id


async def assign_role(conn, user_id: int, role: str) -> bool:
    cur = await conn.execute("SELECT 1 FROM auth.users WHERE id = %s", (user_id,))
    if await cur.fetchone() is None:
        return False
    await conn.execute("INSERT INTO auth.user_roles (user_id, role) VALUES (%s, %s) ON CONFLICT DO NOTHING", (user_id, role))
    return True
