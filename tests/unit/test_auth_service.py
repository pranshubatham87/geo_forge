"""Unit tests for app/services/auth.py.

All tests run without any infrastructure (no DB, no Redis, no Kafka).
"""
from __future__ import annotations

import time
import uuid

import pytest


# ---------------------------------------------------------------------------
# Password hashing
# ---------------------------------------------------------------------------

class TestPasswordHashing:
    def test_hash_returns_argon2id_string(self, valid_env):
        from app.services.auth import hash_password
        h = hash_password("CorrectHorse99")
        assert h.startswith("$argon2id$")

    def test_verify_correct_password_returns_true(self, valid_env):
        from app.services.auth import hash_password, verify_password
        h = hash_password("CorrectHorse99")
        assert verify_password("CorrectHorse99", h) is True

    def test_verify_wrong_password_returns_false(self, valid_env):
        from app.services.auth import hash_password, verify_password
        h = hash_password("CorrectHorse99")
        assert verify_password("WrongPassword99", h) is False

    def test_different_passwords_produce_different_hashes(self, valid_env):
        from app.services.auth import hash_password
        assert hash_password("Password1!") != hash_password("Password1!")
        # Each call uses a fresh random salt

    def test_verify_with_garbage_hash_returns_false(self, valid_env):
        from app.services.auth import verify_password
        assert verify_password("anything", "not-a-valid-hash") is False

    def test_password_needs_rehash_false_for_fresh_hash(self, valid_env):
        from app.services.auth import hash_password, password_needs_rehash
        h = hash_password("CorrectHorse99")
        assert password_needs_rehash(h) is False


# ---------------------------------------------------------------------------
# JWT — access tokens
# ---------------------------------------------------------------------------

class TestAccessToken:
    def _ids(self):
        return uuid.uuid4(), uuid.uuid4()

    def test_create_and_decode_roundtrip(self, valid_env):
        from app.services.auth import create_access_token, decode_access_token
        uid, tid = self._ids()
        token = create_access_token(uid, tid, "admin")
        payload = decode_access_token(token)
        assert payload["sub"] == str(uid)
        assert payload["tenant_id"] == str(tid)
        assert payload["role"] == "admin"
        assert payload["type"] == "access"

    def test_all_required_claims_present(self, valid_env):
        from app.services.auth import create_access_token, decode_access_token
        uid, tid = self._ids()
        token = create_access_token(uid, tid, "write")
        payload = decode_access_token(token)
        for claim in ("sub", "tenant_id", "role", "type", "iat", "exp", "jti"):
            assert claim in payload, f"Missing claim: {claim}"

    def test_expired_token_raises_token_expired_error(self, valid_env, monkeypatch):
        from app.services.auth import create_access_token, decode_access_token, TokenExpiredError
        import app.services.auth as auth_module
        from datetime import timedelta
        # Monkey-patch timedelta so the token is born expired
        original = auth_module.timedelta

        class FakeTD:
            def __new__(cls, **kwargs):
                return original(seconds=-1)

        monkeypatch.setattr(auth_module, "timedelta", FakeTD)
        uid, tid = self._ids()
        token = create_access_token(uid, tid, "read_only")
        with pytest.raises(TokenExpiredError):
            decode_access_token(token)

    def test_tampered_token_raises_invalid_token_error(self, valid_env):
        from app.services.auth import create_access_token, decode_access_token, InvalidTokenError
        uid, tid = self._ids()
        token = create_access_token(uid, tid, "admin")
        tampered = token[:-4] + "XXXX"
        with pytest.raises(InvalidTokenError):
            decode_access_token(tampered)

    def test_refresh_token_rejected_as_access_token(self, valid_env):
        from app.services.auth import create_refresh_token, decode_access_token, InvalidTokenError
        uid, tid = self._ids()
        token = create_refresh_token(uid, tid)
        with pytest.raises(InvalidTokenError):
            decode_access_token(token)

    def test_wrong_secret_raises_invalid_token_error(self, valid_env, monkeypatch):
        from app.services.auth import create_access_token, decode_access_token, InvalidTokenError
        import app.services.auth as auth_module
        uid, tid = self._ids()
        token = create_access_token(uid, tid, "admin")
        # Change secret after signing
        monkeypatch.setattr(auth_module, "_secret", lambda: "completely_different_secret_xyz")
        with pytest.raises(InvalidTokenError):
            decode_access_token(token)

    def test_jti_is_unique_across_calls(self, valid_env):
        from app.services.auth import create_access_token, decode_access_token
        uid, tid = self._ids()
        t1 = decode_access_token(create_access_token(uid, tid, "admin"))
        t2 = decode_access_token(create_access_token(uid, tid, "admin"))
        assert t1["jti"] != t2["jti"]


# ---------------------------------------------------------------------------
# JWT — refresh tokens
# ---------------------------------------------------------------------------

class TestRefreshToken:
    def test_roundtrip(self, valid_env):
        from app.services.auth import create_refresh_token, decode_refresh_token
        uid, tid = uuid.uuid4(), uuid.uuid4()
        token = create_refresh_token(uid, tid)
        payload = decode_refresh_token(token)
        assert payload["sub"] == str(uid)
        assert payload["tenant_id"] == str(tid)
        assert payload["type"] == "refresh"

    def test_refresh_token_has_no_role_claim(self, valid_env):
        from app.services.auth import create_refresh_token, decode_refresh_token
        uid, tid = uuid.uuid4(), uuid.uuid4()
        payload = decode_refresh_token(create_refresh_token(uid, tid))
        assert "role" not in payload

    def test_access_token_rejected_as_refresh_token(self, valid_env):
        from app.services.auth import create_access_token, decode_refresh_token, InvalidTokenError
        uid, tid = uuid.uuid4(), uuid.uuid4()
        token = create_access_token(uid, tid, "admin")
        with pytest.raises(InvalidTokenError):
            decode_refresh_token(token)
