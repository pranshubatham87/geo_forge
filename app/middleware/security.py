"""
Security headers middleware.

Adds HTTP security headers to every response. These headers instruct browsers
to enforce security policies that mitigate common web vulnerabilities (XSS,
clickjacking, MIME sniffing, protocol downgrade attacks).
"""

from __future__ import annotations

from fastapi import Request
from fastapi.responses import Response
from starlette.middleware.base import BaseHTTPMiddleware


class SecurityHeadersMiddleware(BaseHTTPMiddleware):
    """
    Inject security headers into every HTTP response.

    Headers set:
      - X-Content-Type-Options: nosniff
      - X-Frame-Options: DENY
      - X-XSS-Protection: 1; mode=block
      - Referrer-Policy: strict-origin-when-cross-origin
      - Permissions-Policy: geolocation=(), camera=(), microphone=()
      - Strict-Transport-Security: max-age=31536000; includeSubDomains
      - Content-Security-Policy: (see constant below)
    """

    _CSP = (
        "default-src 'self'; "
        "connect-src 'self' ws: wss:; "
        "script-src 'self'; "
        "style-src 'self' 'unsafe-inline'; "
        "img-src 'self' data: https://*.tile.openstreetmap.org"
    )

    async def dispatch(self, request: Request, call_next) -> Response:
        response = await call_next(request)
        response.headers["X-Content-Type-Options"] = "nosniff"
        response.headers["X-Frame-Options"] = "DENY"
        response.headers["X-XSS-Protection"] = "1; mode=block"
        response.headers["Referrer-Policy"] = "strict-origin-when-cross-origin"
        response.headers["Permissions-Policy"] = "geolocation=(), camera=(), microphone=()"
        response.headers["Strict-Transport-Security"] = "max-age=31536000; includeSubDomains"
        response.headers["Content-Security-Policy"] = self._CSP
        return response


class TrustedHostMiddleware:
    """
    Validates the Host header against an allowlist in production.

    Only active when ENVIRONMENT=production. In development and testing
    all Host values are accepted. This prevents HTTP host header injection
    attacks where an attacker manipulates the Host header to poison caches
    or trigger unexpected routing.

    Usage (in create_app):
        app.add_middleware(TrustedHostMiddleware, allowed_hosts=settings.ALLOWED_HOSTS)
    """

    def __init__(
        self, app, allowed_hosts: list[str] | None = None, environment: str = "development"
    ):
        self.app = app
        self.allowed_hosts = set(allowed_hosts or [])
        self.active = environment == "production"

    async def __call__(self, scope, receive, send):
        if self.active and scope["type"] in ("http", "websocket"):
            headers = dict(scope.get("headers", []))
            host = headers.get(b"host", b"").decode("latin-1").split(":")[0]
            if self.allowed_hosts and host not in self.allowed_hosts:
                from starlette.responses import PlainTextResponse

                response = PlainTextResponse("Invalid host header", status_code=400)
                await response(scope, receive, send)
                return
        await self.app(scope, receive, send)
