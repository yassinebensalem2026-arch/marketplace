"""Résilience des appels inter-services : timeout, retry, circuit breaker, bulkhead.

Les quatre protections sont dans UN client (ServiceClient) pour que chaque appel sortant soit protégé
de la même façon et mesuré avec les mêmes métriques.
"""
import asyncio
import logging
import time

import httpx
from prometheus_client import Counter, Gauge, Histogram
from tenacity import AsyncRetrying, retry_if_exception_type, stop_after_attempt, wait_exponential

log = logging.getLogger("resilience")

BREAKER_STATE = Gauge("circuit_breaker_state", "0=fermé, 1=ouvert, 2=semi-ouvert", ["service", "target"])
BREAKER_TRANSITIONS = Counter("circuit_breaker_transitions_total", "Changements d'état du breaker", ["service", "target", "to"])
DOWNSTREAM = Counter("downstream_requests_total", "Appels sortants", ["service", "target", "outcome"])
DOWNSTREAM_LATENCY = Histogram(
    "downstream_request_duration_seconds", "Durée des appels sortants", ["service", "target"],
    buckets=(0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5),
)

CLOSED, OPEN, HALF_OPEN = 0, 1, 2


class DownstreamError(Exception):
    """Le service appelé est indisponible (après retries) ou a répondu en 5xx."""

    def __init__(self, target: str, reason: str):
        super().__init__(f"{target}: {reason}")
        self.target, self.reason = target, reason


class CircuitOpenError(DownstreamError):
    def __init__(self, target: str):
        super().__init__(target, "circuit ouvert")


class BulkheadFullError(DownstreamError):
    def __init__(self, target: str):
        super().__init__(target, "bulkhead saturé")


class _TransientStatus(Exception):
    pass


class CircuitBreaker:
    """Fermé -> (N échecs consécutifs) -> ouvert -> (délai de récupération) -> semi-ouvert -> fermé / ouvert."""

    def __init__(self, service: str, target: str, failure_threshold: int = 5, recovery_timeout: float = 10.0):
        self.service, self.target = service, target
        self.failure_threshold, self.recovery_timeout = failure_threshold, recovery_timeout
        self.state, self.failures, self.opened_at = CLOSED, 0, 0.0
        self._trial_in_flight = False
        BREAKER_STATE.labels(service, target).set(CLOSED)

    def _set(self, state: int) -> None:
        if state != self.state:
            self.state = state
            BREAKER_STATE.labels(self.service, self.target).set(state)
            BREAKER_TRANSITIONS.labels(self.service, self.target, {0: "closed", 1: "open", 2: "half_open"}[state]).inc()
            log.warning("circuit_breaker", extra={"target": self.target, "state": {0: "closed", 1: "open", 2: "half_open"}[state]})

    def allow(self) -> bool:
        if self.state == OPEN:
            if time.monotonic() - self.opened_at >= self.recovery_timeout:
                self._set(HALF_OPEN)
            else:
                return False
        if self.state == HALF_OPEN:
            if self._trial_in_flight:
                return False            # une seule requête d'essai à la fois
            self._trial_in_flight = True
        return True

    def success(self) -> None:
        self._trial_in_flight = False
        self.failures = 0
        self._set(CLOSED)

    def failure(self) -> None:
        self._trial_in_flight = False
        self.failures += 1
        if self.state == HALF_OPEN or self.failures >= self.failure_threshold:
            self.opened_at = time.monotonic()
            self._set(OPEN)


class ServiceClient:
    """Client HTTP vers un autre service : bulkhead -> breaker -> (retry + timeout) -> requête."""

    def __init__(self, service: str, target: str, base_url: str, token_provider=None, *, timeout: float = 2.0,
                 retries: int = 2, failure_threshold: int = 5, recovery_timeout: float = 10.0,
                 max_concurrency: int = 20, transport: httpx.AsyncBaseTransport | None = None):
        self.service, self.target = service, target
        self.token_provider = token_provider
        self.retries = retries
        self.breaker = CircuitBreaker(service, target, failure_threshold, recovery_timeout)
        self._bulkhead = asyncio.Semaphore(max_concurrency)
        self._client = httpx.AsyncClient(base_url=base_url, timeout=httpx.Timeout(timeout, connect=1.0), transport=transport)

    async def aclose(self) -> None:
        await self._client.aclose()

    async def request(self, method: str, path: str, *, json=None, params=None, headers: dict | None = None,
                      idempotent: bool = True) -> httpx.Response:
        """`idempotent=False` désactive le retry (ex. POST sans clé d'idempotence)."""
        try:
            await asyncio.wait_for(self._bulkhead.acquire(), timeout=0.5)     # bulkhead : on n'attend pas sans fin
        except asyncio.TimeoutError:
            DOWNSTREAM.labels(self.service, self.target, "bulkhead_full").inc()
            raise BulkheadFullError(self.target)
        try:
            if not self.breaker.allow():
                DOWNSTREAM.labels(self.service, self.target, "circuit_open").inc()
                raise CircuitOpenError(self.target)
            started = time.perf_counter()
            try:
                response = await self._with_retry(method, path, json, params, headers or {}, idempotent)
            except Exception as exc:
                self.breaker.failure()
                DOWNSTREAM.labels(self.service, self.target, "error").inc()
                raise DownstreamError(self.target, f"{type(exc).__name__}: {exc}") from exc
            finally:
                DOWNSTREAM_LATENCY.labels(self.service, self.target).observe(time.perf_counter() - started)
            self.breaker.success()
            DOWNSTREAM.labels(self.service, self.target, "ok").inc()
            return response
        finally:
            self._bulkhead.release()

    async def _with_retry(self, method, path, json, params, headers, idempotent) -> httpx.Response:
        attempts = (self.retries + 1) if idempotent else 1
        async for attempt in AsyncRetrying(
            stop=stop_after_attempt(attempts), wait=wait_exponential(multiplier=0.1, max=0.5),
            retry=retry_if_exception_type((httpx.TransportError, _TransientStatus)), reraise=True,
        ):
            with attempt:
                hdrs = dict(headers)
                if self.token_provider:
                    hdrs["Authorization"] = f"Bearer {await self.token_provider.get()}"
                response = await self._client.request(method, path, json=json, params=params, headers=hdrs)
                if response.status_code >= 500:
                    raise _TransientStatus(f"HTTP {response.status_code}")
                return response
        raise RuntimeError("unreachable")  # pragma: no cover


class ServiceTokenProvider:
    """Compte technique : obtient un jeton court (rôle service_account) avec client_id / client_secret."""

    def __init__(self, auth_url: str, client_id: str, client_secret: str, transport: httpx.AsyncBaseTransport | None = None):
        self._url, self._id, self._secret = auth_url.rstrip("/"), client_id, client_secret
        self._transport = transport
        self._token: str | None = None
        self._exp = 0.0
        self._lock = asyncio.Lock()

    async def get(self) -> str:
        async with self._lock:
            if self._token is None or time.time() > self._exp - 30:
                async with httpx.AsyncClient(timeout=3.0, transport=self._transport) as client:
                    r = await client.post(f"{self._url}/v1/auth/service-token", json={"client_id": self._id, "client_secret": self._secret})
                    r.raise_for_status()
                    body = r.json()
                self._token = body["access_token"]
                self._exp = time.time() + int(body["expires_in"])
            return self._token
