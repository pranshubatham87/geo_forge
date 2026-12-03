"""Middleware that records per-request Prometheus metrics."""
from __future__ import annotations

import time

from starlette.middleware.base import BaseHTTPMiddleware
from starlette.requests import Request
from starlette.responses import Response

from app.core.metrics import http_request_duration_seconds, http_requests_total

_SKIP_PATHS = frozenset({"/metrics", "/health", "/health/live", "/health/ready"})


class RequestMetricsMiddleware(BaseHTTPMiddleware):
    async def dispatch(self, request: Request, call_next) -> Response:  # type: ignore[override]
        path = request.url.path
        if path in _SKIP_PATHS:
            return await call_next(request)

        start = time.perf_counter()
        response = await call_next(request)
        duration = time.perf_counter() - start

        status = str(response.status_code)
        http_requests_total.labels(
            method=request.method, path=path, status_code=status
        ).inc()
        http_request_duration_seconds.labels(
            method=request.method, path=path
        ).observe(duration)

        return response
