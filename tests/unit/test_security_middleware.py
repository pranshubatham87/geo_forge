"""Unit tests for SecurityHeadersMiddleware and TrustedHostMiddleware."""
from __future__ import annotations

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from app.middleware.security import SecurityHeadersMiddleware, TrustedHostMiddleware


def _make_app_with_security() -> FastAPI:
    app = FastAPI()
    app.add_middleware(SecurityHeadersMiddleware)

    @app.get("/ping")
    def ping():
        return {"ok": True}

    return app


def _make_app_with_trusted_host(
    allowed_hosts: list[str], environment: str = "production"
) -> FastAPI:
    app = FastAPI()
    app.add_middleware(
        TrustedHostMiddleware,
        allowed_hosts=allowed_hosts,
        environment=environment,
    )

    @app.get("/ping")
    def ping():
        return {"ok": True}

    return app


# ── SecurityHeadersMiddleware ─────────────────────────────────────────────────

class TestSecurityHeadersMiddleware:
    def setup_method(self):
        self.client = TestClient(_make_app_with_security())

    def test_x_content_type_options_nosniff(self):
        resp = self.client.get("/ping")
        assert resp.headers["X-Content-Type-Options"] == "nosniff"

    def test_x_frame_options_deny(self):
        resp = self.client.get("/ping")
        assert resp.headers["X-Frame-Options"] == "DENY"

    def test_x_xss_protection(self):
        resp = self.client.get("/ping")
        assert resp.headers["X-XSS-Protection"] == "1; mode=block"

    def test_referrer_policy(self):
        resp = self.client.get("/ping")
        assert resp.headers["Referrer-Policy"] == "strict-origin-when-cross-origin"

    def test_permissions_policy(self):
        resp = self.client.get("/ping")
        assert resp.headers["Permissions-Policy"] == "geolocation=(), camera=(), microphone=()"

    def test_strict_transport_security(self):
        resp = self.client.get("/ping")
        hsts = resp.headers["Strict-Transport-Security"]
        assert "max-age=31536000" in hsts
        assert "includeSubDomains" in hsts

    def test_content_security_policy_present(self):
        resp = self.client.get("/ping")
        csp = resp.headers["Content-Security-Policy"]
        assert "default-src 'self'" in csp

    def test_csp_allows_websocket_connect(self):
        resp = self.client.get("/ping")
        csp = resp.headers["Content-Security-Policy"]
        assert "connect-src" in csp
        assert "ws:" in csp
        assert "wss:" in csp

    def test_csp_allows_tile_images(self):
        resp = self.client.get("/ping")
        csp = resp.headers["Content-Security-Policy"]
        assert "openstreetmap.org" in csp

    def test_all_seven_headers_present(self):
        resp = self.client.get("/ping")
        expected = [
            "X-Content-Type-Options",
            "X-Frame-Options",
            "X-XSS-Protection",
            "Referrer-Policy",
            "Permissions-Policy",
            "Strict-Transport-Security",
            "Content-Security-Policy",
        ]
        for header in expected:
            assert header in resp.headers, f"Missing header: {header}"

    def test_headers_present_on_404(self):
        resp = self.client.get("/nonexistent")
        assert resp.status_code == 404
        assert resp.headers.get("X-Content-Type-Options") == "nosniff"


# ── TrustedHostMiddleware ─────────────────────────────────────────────────────

class TestTrustedHostMiddleware:
    def test_allows_matching_host_in_production(self):
        app = _make_app_with_trusted_host(["api.geostream.io"], environment="production")
        client = TestClient(app, base_url="http://api.geostream.io")
        resp = client.get("/ping", headers={"Host": "api.geostream.io"})
        assert resp.status_code == 200

    def test_rejects_unknown_host_in_production(self):
        app = _make_app_with_trusted_host(["api.geostream.io"], environment="production")
        client = TestClient(app, raise_server_exceptions=False)
        resp = client.get("/ping", headers={"Host": "evil.example.com"})
        assert resp.status_code == 400

    def test_inactive_in_development(self):
        app = _make_app_with_trusted_host(["api.geostream.io"], environment="development")
        client = TestClient(app)
        # Any host accepted in development
        resp = client.get("/ping", headers={"Host": "evil.example.com"})
        assert resp.status_code == 200

    def test_inactive_in_test_environment(self):
        app = _make_app_with_trusted_host(["api.geostream.io"], environment="test")
        client = TestClient(app)
        resp = client.get("/ping", headers={"Host": "anything.example.com"})
        assert resp.status_code == 200

    def test_allows_multiple_hosts(self):
        app = _make_app_with_trusted_host(
            ["api.geostream.io", "www.geostream.io"], environment="production"
        )
        for host in ["api.geostream.io", "www.geostream.io"]:
            client = TestClient(app, base_url=f"http://{host}")
            resp = client.get("/ping", headers={"Host": host})
            assert resp.status_code == 200, f"Expected 200 for host {host}"

    def test_no_allowed_hosts_permits_all_in_production(self):
        # Empty allowlist → no filtering (guard against locking out everyone)
        app = _make_app_with_trusted_host([], environment="production")
        client = TestClient(app)
        resp = client.get("/ping", headers={"Host": "whatever.example.com"})
        assert resp.status_code == 200

    def test_host_with_port_stripped_correctly(self):
        # Host: api.geostream.io:443 → strip port before comparison
        app = _make_app_with_trusted_host(["api.geostream.io"], environment="production")
        client = TestClient(app, base_url="http://api.geostream.io")
        resp = client.get("/ping", headers={"Host": "api.geostream.io:443"})
        assert resp.status_code == 200
