import logging

import jwt
from fastapi import APIRouter, Request, Response

from market_common.app import ApiError
from market_common.metrics import AUTH_DENIED
from market_common.security import create_token, decode_token, principal_from_request, require_roles

from . import repository as repo
from . import service
from .schemas import (VALID_ROLES, LoginRequest, Me, RefreshRequest, RoleAssign, ServiceTokenRequest, TokenResponse,
                      UserCreate, UserOut)
from .settings import ACCESS_TTL, REFRESH_TTL, SERVICE, SERVICE_TTL

log = logging.getLogger("auth")
router = APIRouter()


def _user_out(r) -> UserOut:
    return UserOut(id=r["id"], email=r["email"], roles=list(r["roles"]), is_service=r["is_service"], active=r["active"])


@router.post("/v1/auth/login", response_model=TokenResponse, tags=["auth"])
async def login(body: LoginRequest, request: Request):
    async with request.app.state.pool.connection() as conn:
        user = await repo.get_by_email(conn, body.email)
    ok = await service.verify_password(body.password, user["password_hash"] if user else None)
    if not ok or not user["active"]:
        AUTH_DENIED.labels(SERVICE, "401").inc()
        log.warning("login_failed", extra={"user": body.email})
        raise ApiError(401, "invalid_credentials", "Identifiant ou mot de passe incorrect")
    if user["is_service"]:
        raise ApiError(403, "service_account_login_forbidden", "Un compte technique ne se connecte pas à l'écran")
    roles = list(user["roles"])
    log.info("login_ok", extra={"user": body.email, "roles": roles})
    return TokenResponse(access_token=create_token(body.email, roles, ACCESS_TTL()),
                         refresh_token=create_token(body.email, roles, REFRESH_TTL(), "refresh"),
                         expires_in=ACCESS_TTL(), roles=roles)


@router.post("/v1/auth/refresh", response_model=TokenResponse, tags=["auth"])
async def refresh(body: RefreshRequest, request: Request):
    try:
        principal = decode_token(body.refresh_token, expected_type="refresh")
    except jwt.PyJWTError:
        raise ApiError(401, "invalid_refresh_token", "Jeton de renouvellement invalide ou expiré")
    async with request.app.state.pool.connection() as conn:
        user = await repo.get_by_email(conn, principal.sub)
    if not user or not user["active"]:                 # les rôles sont relus en base : une révocation s'applique au renouvellement
        raise ApiError(401, "invalid_refresh_token", "Compte inconnu ou désactivé")
    roles = list(user["roles"])
    return TokenResponse(access_token=create_token(principal.sub, roles, ACCESS_TTL()), expires_in=ACCESS_TTL(), roles=roles)


@router.post("/v1/auth/service-token", response_model=TokenResponse, tags=["auth"])
async def service_token(body: ServiceTokenRequest, request: Request):
    async with request.app.state.pool.connection() as conn:
        user = await repo.get_by_email(conn, body.client_id)
    ok = await service.verify_password(body.client_secret, user["password_hash"] if user else None)
    if not ok or not user["is_service"] or not user["active"]:
        AUTH_DENIED.labels(SERVICE, "401").inc()
        log.warning("service_token_refused", extra={"user": body.client_id})
        raise ApiError(401, "invalid_credentials", "Identifiants du compte technique invalides")
    return TokenResponse(access_token=create_token(body.client_id, ["service_account"], SERVICE_TTL()),
                         expires_in=SERVICE_TTL(), roles=["service_account"])


@router.get("/v1/auth/verify", status_code=204, tags=["auth"])
async def verify(request: Request):
    """Appelé par la gateway (auth_request) pour chaque requête : signature + expiration du jeton."""
    principal = principal_from_request(request, SERVICE)
    return Response(status_code=204, headers={"X-User-Id": principal.sub, "X-User-Roles": ",".join(principal.roles)})


@router.get("/v1/auth/me", response_model=Me, tags=["auth"])
async def me(request: Request):
    p = principal_from_request(request, SERVICE)
    return Me(sub=p.sub, roles=list(p.roles))


@router.get("/v1/admin/users", response_model=list[UserOut], tags=["admin"])
async def list_users(request: Request, _=require_roles("admin")):
    async with request.app.state.pool.connection() as conn:
        return [_user_out(r) for r in await repo.list_users(conn)]


@router.post("/v1/admin/users", response_model=UserOut, status_code=201, tags=["admin"])
async def create_user(body: UserCreate, request: Request, principal=require_roles("admin")):
    bad = [r for r in body.roles if r not in VALID_ROLES]
    if bad:
        raise ApiError(422, "unknown_role", f"Rôle(s) inconnu(s) : {', '.join(bad)}")
    pw = await service.hash_password(body.password)
    async with request.app.state.pool.connection() as conn:
        if await repo.get_by_email(conn, body.email):
            raise ApiError(409, "user_exists", "Cet email existe déjà")
        async with conn.transaction():
            await repo.create_user(conn, body.email, pw, False, body.roles)
        user = await repo.get_by_email(conn, body.email)
    log.info("user_created", extra={"user": principal.sub, "action": "create_user", "target": body.email})
    return _user_out(user)


@router.post("/v1/admin/roles", response_model=UserOut, tags=["admin"])
async def assign_role(body: RoleAssign, request: Request, principal=require_roles("admin")):
    if body.role not in VALID_ROLES:
        raise ApiError(422, "unknown_role", f"Rôle inconnu : {body.role}")
    async with request.app.state.pool.connection() as conn:
        if not await repo.assign_role(conn, body.user_id, body.role):
            raise ApiError(404, "user_not_found", "Utilisateur introuvable")
        rows = [r for r in await repo.list_users(conn) if r["id"] == body.user_id]
    log.info("role_assigned", extra={"user": principal.sub, "action": "assign_role", "target": body.user_id, "role": body.role})
    return _user_out(rows[0])
