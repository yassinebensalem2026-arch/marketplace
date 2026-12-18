"""Santé des services calculée à partir des VRAIES métriques Prometheus (rien n'est écrit à la main)."""
import logging
import os

import httpx

from market_common.resilience import DownstreamError, ServiceClient

log = logging.getLogger("dashboard")

ERROR_RATE_DEGRADED = 0.01      # > 1 % de 5xx
P95_DEGRADED_S = 0.5            # p95 > 500 ms

# (libellé affiché, job Prometheus, valeur du label `service` dans nos métriques HTTP)
SERVICES = [
    ("Service Commandes", "orders-service", "orders-service"),
    ("Service Stock", "inventory-service", "inventory-service"),
    ("Service Paiement", "payments-service", "payments-service"),
    ("Service Catalogue", "catalog-service", "catalog-service"),
    ("Service Auth", "auth-service", "auth-service"),
    ("API Dashboard", "dashboard-service", "dashboard-service"),
]

Q_P95 = "histogram_quantile(0.95, sum by (le, service) (rate(http_request_duration_seconds_bucket[1m])))"
Q_ERR = 'sum by (service) (rate(http_requests_total{status=~"5.."}[1m])) / sum by (service) (rate(http_requests_total[1m]))'
Q_RATE = "sum by (service) (rate(http_requests_total[1m]))"
Q_UP = "up"
# La passerelle nginx n'expose pas de métriques Prometheus : on agrège celles de tous les services (trafic traité derrière elle).
Q_GW_P95 = "histogram_quantile(0.95, sum by (le) (rate(http_request_duration_seconds_bucket[1m])))"
Q_GW_ERR = 'sum(rate(http_requests_total{status=~"5.."}[1m])) / sum(rate(http_requests_total[1m]))'
Q_GW_RATE = "sum(rate(http_requests_total[1m]))"
Q_LAG = "sum(spark_stream_lag_messages)"
Q_THROUGHPUT = "sum(spark_stream_input_rows_per_second)"
Q_STALL = "time() - max(spark_stream_last_batch_timestamp_seconds)"
Q_BREAKERS = "max by (service, target) (circuit_breaker_state)"


async def _query(client: ServiceClient, expr: str) -> list[dict]:
    r = await client.request("GET", "/api/v1/query", params={"query": expr})
    r.raise_for_status()
    return r.json()["data"]["result"]


def _num(result: list[dict], label: str | None = None, key: str | None = None) -> float | None:
    for row in result:
        if label is None or row["metric"].get(label) == key:
            v = float(row["value"][1])
            return None if v != v else v          # NaN -> None (aucun trafic sur la fenêtre)
    return None


def _status(up: bool, err: float | None, p95: float | None) -> str:
    if not up:
        return "down"
    if (err is not None and err > ERROR_RATE_DEGRADED) or (p95 is not None and p95 > P95_DEGRADED_S):
        return "degraded"
    return "ok"


async def gateway_alive() -> bool:
    """La passerelle nginx répond-elle ? (/healthz). Sans GATEWAY_HEALTH_URL (tests), on la suppose vivante."""
    url = os.environ.get("GATEWAY_HEALTH_URL")
    if not url:
        return True
    try:
        async with httpx.AsyncClient(timeout=1.5) as c:
            return (await c.get(url)).status_code == 200
    except Exception:
        return False


async def platform_health(prom: ServiceClient) -> dict:
    try:
        p95, err, rate, up, gw_p95, gw_err, gw_rate, lag, thr, stall, brk = [await _query(prom, q) for q in (
            Q_P95, Q_ERR, Q_RATE, Q_UP, Q_GW_P95, Q_GW_ERR, Q_GW_RATE, Q_LAG, Q_THROUGHPUT, Q_STALL, Q_BREAKERS)]
    except (DownstreamError, Exception) as exc:
        log.warning("prometheus_unavailable", extra={"error": str(exc)})
        return {"available": False, "services": [], "pipeline": None, "breakers": []}

    def is_up(job: str) -> bool:
        return any(r["metric"].get("job") == job and r["value"][1] == "1" for r in up)

    services = []
    gw_up = await gateway_alive()
    g_err, g_p95 = _num(gw_err), _num(gw_p95)
    services.append({"name": "API Gateway", "latency_ms": round(g_p95 * 1000) if g_p95 is not None else None,
                     "error_rate_pct": round(g_err * 100, 2) if g_err is not None else None,
                     "requests_per_s": round(_num(gw_rate) or 0, 2), "status": _status(gw_up, g_err, g_p95)})
    for label, job, svc in SERVICES:
        e, l = _num(err, "service", svc), _num(p95, "service", svc)
        services.append({"name": label, "latency_ms": round(l * 1000) if l is not None else None,
                         "error_rate_pct": round(e * 100, 2) if e is not None else None,
                         "requests_per_s": round(_num(rate, "service", svc) or 0, 2), "status": _status(is_up(job), e, l)})

    spark_up, lag_v, thr_v, stall_v = is_up("spark-streaming"), _num(lag), _num(thr), _num(stall)
    pipeline_status = "down" if not spark_up else ("degraded" if (lag_v or 0) > 1000 or (stall_v or 0) > 60 else "ok")
    pipeline = {"name": "Pipeline Kafka — Spark Streaming", "lag_messages": lag_v, "throughput_msg_s": thr_v,
                "seconds_since_last_batch": stall_v, "status": pipeline_status}
    breakers = [{"service": r["metric"]["service"], "target": r["metric"]["target"],
                 "state": {"0": "closed", "1": "open", "2": "half_open"}.get(str(int(float(r["value"][1]))), "?")} for r in brk]
    return {"available": True, "services": services, "pipeline": pipeline, "breakers": breakers}


async def firing_alerts(prom: ServiceClient) -> list[dict]:
    try:
        r = await prom.request("GET", "/api/v1/alerts")
        r.raise_for_status()
    except Exception:
        return []
    return [{"name": a["labels"].get("alertname"), "service": a["labels"].get("service") or a["labels"].get("job"),
             "severity": a["labels"].get("severity", "warning"), "summary": a.get("annotations", {}).get("summary", ""),
             "since": a.get("activeAt")} for a in r.json()["data"]["alerts"] if a["state"] == "firing"]
