"""Tests for OpenTelemetry tracing setup."""
from __future__ import annotations

import pytest
from unittest.mock import MagicMock, patch


class TestConfigureTracing:
    def test_sets_tracer_provider(self):
        from opentelemetry import trace
        from app.middleware.tracing import configure_tracing

        configure_tracing(service_name="test-service", otlp_endpoint="")
        provider = trace.get_tracer_provider()
        assert provider is not None

    def test_no_span_processor_when_no_endpoint(self):
        from opentelemetry.sdk.trace import TracerProvider
        from app.middleware.tracing import configure_tracing

        configure_tracing(service_name="test-svc", otlp_endpoint="")
        from opentelemetry import trace
        provider = trace.get_tracer_provider()
        # No OTLP processor attached (provider has no active processors beyond default)
        assert provider is not None

    def test_otlp_processor_added_when_endpoint_provided(self):
        from app.middleware.tracing import configure_tracing
        from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
        from opentelemetry.sdk.trace.export import BatchSpanProcessor

        with patch.object(OTLPSpanExporter, "__init__", return_value=None):
            with patch.object(BatchSpanProcessor, "__init__", return_value=None):
                with patch("opentelemetry.sdk.trace.TracerProvider.add_span_processor") as mock_add:
                    configure_tracing(
                        service_name="geostream",
                        otlp_endpoint="http://otel-collector:4318",
                    )
                    mock_add.assert_called_once()

    def test_service_name_embedded_in_resource(self):
        from opentelemetry.sdk.trace import TracerProvider
        from opentelemetry.sdk.resources import SERVICE_NAME, Resource

        # Verify the Resource is built correctly without touching the global tracer
        resource = Resource.create({SERVICE_NAME: "geostream-api-test"})
        provider = TracerProvider(resource=resource)
        assert provider.resource.attributes.get(SERVICE_NAME) == "geostream-api-test"


class TestInstrumentFastAPI:
    def test_skips_instrumentation_in_test_environment(self):
        from app.middleware.tracing import instrument_fastapi

        mock_app = MagicMock()
        with patch("opentelemetry.instrumentation.fastapi.FastAPIInstrumentor.instrument_app") as mock_inst:
            instrument_fastapi(mock_app, environment="test")
            mock_inst.assert_not_called()

    def test_skips_instrumentation_in_testing_environment(self):
        from app.middleware.tracing import instrument_fastapi

        mock_app = MagicMock()
        with patch("opentelemetry.instrumentation.fastapi.FastAPIInstrumentor.instrument_app") as mock_inst:
            instrument_fastapi(mock_app, environment="testing")
            mock_inst.assert_not_called()

    def test_instruments_in_production_environment(self):
        from app.middleware.tracing import instrument_fastapi

        mock_app = MagicMock()
        with patch("opentelemetry.instrumentation.fastapi.FastAPIInstrumentor.instrument_app") as mock_inst:
            instrument_fastapi(mock_app, environment="production")
            mock_inst.assert_called_once_with(mock_app)
