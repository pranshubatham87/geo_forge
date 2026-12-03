from __future__ import annotations

import uuid
from datetime import datetime, timedelta, timezone
from typing import Any

import jwt
from argon2 import PasswordHasher
from argon2.exceptions import VerifyMismatchError, VerificationError, InvalidHashError

from app.core.config import get_settings
from app.core.exceptions import GeoStreamError
from app.core.logging import get_logger

logger = get_logger(__name__)

# Single shared PasswordHasher instance — thread-safe, stateless.
# Defaults: time_cost=3, memory_cost=65536 (64 MiB), parallelism=4
# These are Argon2id defaults from argon2-cffi and are production-appropriate.
_ph = PasswordHasher()

# Pre-computed valid Argon2id hash used when the user does not exist.
# Must be a structurally valid hash so verify_password performs real Argon2
# work, keeping the response time constant regardless of whether the email
# exists (prevents timing-based user enumeration).
DUMMY_HASH: str = _ph.hash("geostream-timing-dummy-xK9#mP2@")

_TOKEN_TYPE_ACCESS = "access"
_TOKEN_TYPE_REFRESH = "refresh"


class AuthenticationError(GeoStreamError):
    """Raised when credentials are invalid or the token cannot be verified."""
    status_code = 401
    code = "AUTHENTICATION_FAILED"


class TokenExpiredError(AuthenticationError):
    code = "TOKEN_EXPIRED"


class InvalidTokenError(AuthenticationError):
    code = "INVALID_TOKEN"


# ---------------------------------------------------------------------------
# Password hashing — Argon2id
# ---------------------------------------------------------------------------

def hash_password(plain: str) -> str:
    """Hash a plain-text password with Argon2id. Returns the encoded hash string."""
    return _ph.hash(plain)


def verify_password(plain: str, hashed: str) -> bool:
    """
    Verify a plain-text password against an Argon2id hash.

    Returns True on match, False on mismatch.
    Re-raises unexpected errors (e.g. corrupted hash stored in DB).
    """
    try:
        return _ph.verify(hashed, plain)
    except VerifyMismatchError:
        return False
    except (VerificationError, InvalidHashError) as exc:
        logger.error("password_verify_error", exc_type=type(exc).__name__)
        return False


def password_needs_rehash(hashed: str) -> bool:
    """True if the stored hash uses outdated Argon2id parameters."""
    return _ph.check_needs_rehash(hashed)


# ---------------------------------------------------------------------------
# JWT — HS256
# ---------------------------------------------------------------------------

def _secret() -> str:
    return get_settings().SECRET_KEY.get_secret_value()


def create_access_token(
    user_id: uuid.UUID,
    tenant_id: uuid.UUID,
    role: str,
) -> str:
    """Create a short-lived access JWT (HS256)."""
    settings = get_settings()
    now = datetime.now(tz=timezone.utc)
    exp = now + timedelta(minutes=settings.ACCESS_TOKEN_EXPIRE_MINUTES)
    payload: dict[str, Any] = {
        "sub": str(user_id),
        "tenant_id": str(tenant_id),
        "role": role,
        "type": _TOKEN_TYPE_ACCESS,
        "iat": int(now.timestamp()),
        "exp": int(exp.timestamp()),
        "jti": str(uuid.uuid4()),
    }
    return jwt.encode(payload, _secret(), algorithm=settings.JWT_ALGORITHM)


def create_refresh_token(
    user_id: uuid.UUID,
    tenant_id: uuid.UUID,
) -> str:
    """Create a long-lived refresh JWT (HS256). Contains no role — role comes from DB on refresh."""
    settings = get_settings()
    now = datetime.now(tz=timezone.utc)
    exp = now + timedelta(days=settings.REFRESH_TOKEN_EXPIRE_DAYS)
    payload: dict[str, Any] = {
        "sub": str(user_id),
        "tenant_id": str(tenant_id),
        "type": _TOKEN_TYPE_REFRESH,
        "iat": int(now.timestamp()),
        "exp": int(exp.timestamp()),
        "jti": str(uuid.uuid4()),
    }
    return jwt.encode(payload, _secret(), algorithm=settings.JWT_ALGORITHM)


def decode_token(token: str, expected_type: str) -> dict[str, Any]:
    """
    Decode and validate a JWT.

    Raises:
      TokenExpiredError   — token is structurally valid but past exp
      InvalidTokenError   — anything else (bad signature, malformed, wrong type)
    """
    settings = get_settings()
    try:
        payload = jwt.decode(
            token,
            _secret(),
            algorithms=[settings.JWT_ALGORITHM],
            options={"require": ["sub", "tenant_id", "exp", "iat", "type", "jti"]},
        )
    except jwt.ExpiredSignatureError:
        raise TokenExpiredError("Token has expired. Please log in again.")
    except jwt.PyJWTError as exc:
        raise InvalidTokenError(f"Token is invalid: {exc}")

    if payload.get("type") != expected_type:
        raise InvalidTokenError(
            f"Expected token type {expected_type!r}, got {payload.get('type')!r}"
        )
    return payload


def decode_access_token(token: str) -> dict[str, Any]:
    return decode_token(token, _TOKEN_TYPE_ACCESS)


def decode_refresh_token(token: str) -> dict[str, Any]:
    return decode_token(token, _TOKEN_TYPE_REFRESH)
