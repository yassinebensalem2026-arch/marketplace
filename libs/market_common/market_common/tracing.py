"""Traces OpenTelemetry (export OTLP/HTTP vers Jaeger). Désactivé si OTEL_EXPORTER_OTLP_ENDPOINT est vide."""
import logging

from .config import env

log = logging.getLogger("tracing")


def setup_tracing(app, service: str) -> None:
    endpoint = env("OTEL_EXPORTER_OTLP_ENDPOINT", "")
    if not endpoint:
        return
    from opentelemetry import trace
    from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
    from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
    from opentelemetry.instrumentation.httpx import HTTPXClientInstrumentor
    from opentelemetry.sdk.resources import Resource
    from opentelemetry.sdk.trace import TracerProvider
    from opentelemetry.sdk.trace.export import BatchSpanProcessor

    provider = TracerProvider(resource=Resource.create({"service.name": service}))
    provider.add_span_processor(BatchSpanProcessor(OTLPSpanExporter(endpoint=endpoint.rstrip("/") + "/v1/traces")))
    trace.set_tracer_provider(provider)
    FastAPIInstrumentor.instrument_app(app, excluded_urls="metrics,healthz,readyz")
    HTTPXClientInstrumentor().instrument()
    log.info("tracing_enabled", extra={"endpoint": endpoint})
