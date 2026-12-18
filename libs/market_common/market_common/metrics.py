"""Métriques Prometheus communes : mêmes noms dans tous les services (contrat d'observabilité)."""
import time

from prometheus_client import CONTENT_TYPE_LATEST, Counter, Gauge, Histogram, generate_latest
from starlette.responses import Response

REQUESTS = Counter("http_requests_total", "Requêtes HTTP traitées", ["service", "method", "route", "status"])
LATENCY = Histogram(
    "http_request_duration_seconds", "Durée des requêtes HTTP", ["service", "method", "route"],
    buckets=(0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10),
)
IN_PROGRESS = Gauge("http_requests_in_progress", "Requêtes en cours", ["service"])
AUTH_DENIED = Counter("auth_denied_total", "Refus d'accès (401 / 403)", ["service", "status"])

_SKIP = {"/metrics", "/healthz", "/readyz"}


class MetricsMiddleware:
    """Middleware ASGI pur (pas de BaseHTTPMiddleware) : mesure durée et statut par route."""

    def __init__(self, app, service: str):
        self.app = app
        self.service = service

    async def __call__(self, scope, receive, send):
        if scope["type"] != "http" or scope["path"] in _SKIP:
            return await self.app(scope, receive, send)
        status = {"code": 500}
        start = time.perf_counter()
        IN_PROGRESS.labels(self.service).inc()

        async def send_wrapper(message):
            if message["type"] == "http.response.start":
                status["code"] = message["status"]
            await send(message)

        try:
            await self.app(scope, receive, send_wrapper)
        finally:
            route = getattr(scope.get("route"), "path", None) or "unmatched"
            elapsed = time.perf_counter() - start
            IN_PROGRESS.labels(self.service).dec()
            REQUESTS.labels(self.service, scope["method"], route, str(status["code"])).inc()
            LATENCY.labels(self.service, scope["method"], route).observe(elapsed)


def metrics_response() -> Response:
    return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)
