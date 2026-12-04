from __future__ import annotations

import uuid

from fastapi import Depends, HTTPException, Request
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from app.core.exceptions import ForbiddenError  # ForbiddenError used in require_role
from app.database.session import get_db
from app.models.tenant import Tenant
from app.models.user import User
from app.services.auth import InvalidTokenError, decode_access_token


class _Bearer401(HTTPBearer):
    """HTTPBearer that raises 401 (not 403) when Authorization header is absent."""

    async def __call__(self, request: Request) -> HTTPAuthorizationCredentials | None:
        try:
            return await super().__call__(request)
        except HTTPException:
            raise HTTPException(status_code=401, detail="Bearer token required.")


_bearer = _Bearer401(auto_error=True)

# ---------------------------------------------------------------------------
# Role ordering — higher index = more privileged
# ---------------------------------------------------------------------------
_ROLE_RANK: dict[str, int] = {
    "read_only": 0,
    "write": 1,
    "admin": 2,
}


async def get_current_user(
    credentials: HTTPAuthorizationCredentials = Depends(_bearer),
    db: AsyncSession = Depends(get_db),
) -> User:
    """
    Extract Bearer token → decode → load user from DB.

    Security invariants enforced here:
      - Token must be a valid, unexpired access token (HS256, correct type claim)
      - User row must exist AND belong to the tenant in the token
        (WHERE user_id = :sub AND tenant_id = :tenant_id)
      - User must be active (is_active = True)
      - Tenant must be active (is_active = True)

    We deliberately do NOT trust the role in the token for authorization checks;
    we reload it from the DB so revoked role changes take effect immediately.
    """
    payload = decode_access_token(credentials.credentials)

    try:
        user_id = uuid.UUID(payload["sub"])
        tenant_id = uuid.UUID(payload["tenant_id"])
    except (KeyError, ValueError):
        raise InvalidTokenError("Token contains invalid sub or tenant_id.")

    # Load user with explicit tenant_id predicate — prevents cross-tenant escalation
    result = await db.execute(
        select(User).where(User.id == user_id).where(User.tenant_id == tenant_id)
    )
    user: User | None = result.scalar_one_or_none()

    if user is None or not user.is_active:
        # Use InvalidTokenError (401) in both cases — a 403 for inactive vs a 401
        # for not-found would reveal whether the account exists and is disabled.
        raise InvalidTokenError("Authentication failed.")

    # Verify the tenant itself is still active
    tenant_result = await db.execute(select(Tenant).where(Tenant.id == tenant_id))
    tenant: Tenant | None = tenant_result.scalar_one_or_none()
    if tenant is None or not tenant.is_active:
        raise InvalidTokenError("Authentication failed.")

    return user


async def get_current_active_user(
    user: User = Depends(get_current_user),
) -> User:
    """Alias for get_current_user; use when you want to be explicit."""
    return user


def require_role(minimum_role: str):
    """
    Dependency factory: requires the authenticated user to have at least `minimum_role`.

    Usage:
        @router.post("/...", dependencies=[Depends(require_role("write"))])
    """

    async def _check(user: User = Depends(get_current_active_user)) -> User:
        user_rank = _ROLE_RANK.get(user.role, -1)
        required_rank = _ROLE_RANK.get(minimum_role, 999)
        if user_rank < required_rank:
            raise ForbiddenError(
                f"This action requires the '{minimum_role}' role. " f"Your role is '{user.role}'."
            )
        return user

    return _check
