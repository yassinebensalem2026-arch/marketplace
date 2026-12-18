"""Clients des services appelés par Commandes (seul service qui en appelle d'autres)."""
from market_common.resilience import ServiceClient, ServiceTokenProvider

from . import settings as s


def build_clients(transport_overrides: dict | None = None):
    t = transport_overrides or {}
    provider = ServiceTokenProvider(s.AUTH_URL(), "svc:orders-api", s.env("SVC_ORDERS_SECRET", ""), transport=t.get("auth"))

    def client(target, url):
        return ServiceClient(s.SERVICE, target, url, provider, timeout=s.CLIENT_TIMEOUT_S(), retries=2,
                             failure_threshold=s.BREAKER_THRESHOLD(), recovery_timeout=s.BREAKER_RECOVERY_S(), transport=t.get(target))

    return {"catalog": client("catalog", s.CATALOG_URL()), "inventory": client("inventory", s.INVENTORY_URL()), "payments": client("payments", s.PAYMENTS_URL())}
