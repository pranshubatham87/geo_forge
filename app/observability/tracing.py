"""
OpenTelemetry distributed tracing setup for GeoStream.

Tracing is optional: if OTEL_EXPORTER_OTLP_ENDPOINT is not set, a no-op
TracerProvider is installed and no spans are exported. This allows the
application to run without an OpenTelemetry collector in development.

Usage in app lifespan:
    from app.observability.tracing import setup_tracing, instrument_app
    setup_tracing(settings.SERVICE_NAME, settings.OTEL_SERVICE_VERSION, settings.OTEL_EXPORTER_OTLP_ENDPOINT)
    # ... after app = FastAPI():
    instrument_app(app)
"""
from __future__ import annotations

from typing import Optional

from opentelemetry import trace
from opentelemetry.instrumentation.fastapi import FastAPIInstrumentor
from opentelemetry.sdk.resources import Resource
from opentelemetry.sdk.trace import TracerProvider
from opentelemetry.sdk.trace.export import BatchSpanProcessor

from app.core.logging import get_logger

logger = get_logger(__name__)


def setup_tracing(
    service_name: str,
    service_version: str,
    otlp_endpoint: Optional[str],
) -> None:
    """
    Initialize OpenTelemetry tracing.

    When otlp_endpoint is None, a TracerProvider with no exporters is installed.
    Traces are created but never exported — zero overhead for span creation is
    NOT guaranteed, but the network overhead is eliminated.

    When otlp_endpoint is set, spans are batched and sent via OTLP gRPC.
    """
    resource = Resource.create({
        "service.name": service_name,
        "service.version": service_version,
    })
    provider = TracerProvider(resource=resource)

    if otlp_endpoint:
        try:
            from opentelemetry.exporter.otlp.proto.grpc.trace_exporter import OTLPSpanExporter
            exporter = OTLPSpanExporter(endpoint=otlp_endpoint, insecure=True)
            provider.add_span_processor(BatchSpanProcessor(exporter))
            logger.info(
                "otel_tracing_initialized",
                endpoint=otlp_endpoint,
                service=service_name,
            )
        except Exception as exc:
            logger.warning(
                "otel_tracing_exporter_failed",
                error=str(exc),
                endpoint=otlp_endpoint,
            )
    else:
        logger.info(
            "otel_tracing_no_op",
            reason="OTEL_EXPORTER_OTLP_ENDPOINT not set",
        )

    trace.set_tracer_provider(provider)


def instrument_app(app) -> None:
    """
    Instrument a FastAPI application with OpenTelemetry.

    Must be called after create_app() returns and after setup_tracing().
    Adds automatic span creation for every HTTP request.
    """
    FastAPIInstrumentor.instrument_app(app)


def get_tracer(name: str):
    """Return a tracer for the given instrumentation scope name."""
    return trace.get_tracer(name)
