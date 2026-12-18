"""Authentification (JWT HS256) et autorisation (RBAC) communes à tous les services.

401 = jeton absent / invalide / expiré (vérifié à la gateway ET dans chaque service)
403 = jeton valide mais rôle insuffisant (vérifié dans chaque service)
"""
import logging
import time
from dataclasses import dataclass

import jwt
from fastapi import Depends, HTTPException, Request

from .config import env
from .metrics import AUTH_DENIED

log = logging.getLogger("security")
ALGORITHM = "HS256"
ISSUER = "market-auth"

ROLES = ("admin", "catalog_manager", "analyst", "logistics", "service_account", "customer")


@dataclass(frozen=True)
class Principal:
    sub: str
    roles: tuple[str, ...]

    def has_any(self, *roles: str) -> bool:
        return any(r in self.roles for r in roles)


def _secret() -> str:
    return env("JWT_SECRET", required=True)


def create_token(sub: str, roles: list[str], ttl_seconds: int, token_type: str = "access") -> str:
    """Le jeton ne contient que l'identifiant, les rôles et l'expiration : aucune donnée sensible."""
    now = int(time.time())
    claims = {"sub": sub, "roles": roles, "typ": token_type, "iss": ISSUER, "iat": now, "exp": now + ttl_seconds}
    return jwt.encode(claims, _secret(), algorithm=ALGORITHM)


def decode_token(token: str, expected_type: str = "access") -> Principal:
    claims = jwt.decode(token, _secret(), algorithms=[ALGORITHM], issuer=ISSUER, options={"require": ["exp", "sub", "iss"]})
    if claims.get("typ") != expected_type:
        raise jwt.InvalidTokenError("type de jeton inattendu")
    return Principal(sub=claims["sub"], roles=tuple(claims.get("roles", [])))


def principal_from_request(request: Request, service: str = "unknown") -> Principal:
    """Extrait le Principal du header Authorization. Lève 401 sinon. Utilisable hors dépendance (GraphQL)."""
    header = request.headers.get("authorization", "")
    scheme, _, token = header.partition(" ")
    action = f"{request.method} {request.url.path}"
    if scheme.lower() != "bearer" or not token:
        _deny(service, 401, "anonymous", action, "jeton absent")
        raise HTTPException(401, "Jeton absent", headers={"WWW-Authenticate": "Bearer"})
    try:
        return decode_token(token)
    except jwt.ExpiredSignatureError:
        _deny(service, 401, "unknown", action, "jeton expiré")
        raise HTTPException(401, "Jeton expiré", headers={"WWW-Authenticate": "Bearer"})
    except jwt.PyJWTError as exc:
        _deny(service, 401, "unknown", action, f"jeton invalide: {exc}")
        raise HTTPException(401, "Jeton invalide", headers={"WWW-Authenticate": "Bearer"})


def _deny(service: str, status: int, user: str, action: str, reason: str) -> None:
    AUTH_DENIED.labels(service, str(status)).inc()
    log.warning("access_denied", extra={"status": status, "user": user, "action": action, "reason": reason})


def require_roles(*allowed: str):
    """Dépendance FastAPI réutilisable : `Depends(require_roles("admin", "analyst"))`.

    Principe du moindre droit : en cas de doute, on refuse.
    """
    service_name = env("SERVICE_NAME", "service")

    def dependency(request: Request) -> Principal:
        principal = principal_from_request(request, service_name)
        if not principal.has_any(*allowed):
            _deny(service_name, 403, principal.sub, f"{request.method} {request.url.path}", f"rôles {principal.roles} ∉ {allowed}")
            raise HTTPException(403, "Rôle insuffisant pour cette action")
        return principal

    return Depends(dependency)
