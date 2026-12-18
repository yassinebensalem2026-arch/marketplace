"""Fabrique d'application FastAPI : logs JSON, métriques, traces, erreurs homogènes, health checks."""
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI, HTTPException, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse

from .config import env
from .logging_setup import setup_logging
from .metrics import MetricsMiddleware, metrics_response
from .tracing import setup_tracing

log = logging.getLogger("app")


class ApiError(Exception):
    """Erreur métier renvoyée au format {"code", "message"} (voir les contrats OpenAPI)."""

    def __init__(self, status: int, code: str, message: str, **extra):
        self.status, self.code, self.message, self.extra = status, code, message, extra


def create_app(service: str, title: str, startup=None, shutdown=None, readiness=None) -> FastAPI:
    setup_logging(service, env("LOG_LEVEL", "INFO"))

    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if startup:
            await startup(app)
        log.info("service_started", extra={"service_name": service})
        try:
            yield
        finally:
            if shutdown:
                await shutdown(app)

    app = FastAPI(title=title, version="1.0.0", lifespan=lifespan)
    app.add_middleware(MetricsMiddleware, service=service)

    @app.exception_handler(ApiError)
    async def _api_error(_: Request, exc: ApiError):
        return JSONResponse({"code": exc.code, "message": exc.message, **exc.extra}, status_code=exc.status)

    @app.exception_handler(HTTPException)
    async def _http_error(_: Request, exc: HTTPException):
        return JSONResponse({"code": f"http_{exc.status_code}", "message": str(exc.detail)}, status_code=exc.status_code,
                            headers=getattr(exc, "headers", None))

    @app.exception_handler(RequestValidationError)
    async def _validation_error(_: Request, exc: RequestValidationError):
        errors = [{"loc": list(e["loc"]), "msg": e["msg"]} for e in exc.errors()]
        return JSONResponse({"code": "validation_error", "message": "Requête invalide", "details": errors}, status_code=422)

    @app.get("/healthz", include_in_schema=False)
    async def healthz():
        return {"status": "ok", "service": service}

    @app.get("/readyz", include_in_schema=False)
    async def readyz():
        if readiness:
            try:
                await readiness(app)
            except Exception as exc:
                return JSONResponse({"status": "not_ready", "error": str(exc)}, status_code=503)
        return {"status": "ready", "service": service}

    @app.get("/metrics", include_in_schema=False)
    async def metrics():
        return metrics_response()

    setup_tracing(app, service)
    return app
