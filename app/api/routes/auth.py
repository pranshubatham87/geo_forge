from __future__ import annotations

import uuid
from datetime import datetime, timezone

from fastapi import APIRouter, Depends, status
from sqlalchemy import select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.schemas.auth import (
    AccessTokenResponse,
    LoginRequest,
    RefreshRequest,
    RegisterRequest,
    TokenResponse,
)
from app.api.schemas.user import RegisterResponse, TenantResponse, UserResponse
from app.core.config import get_settings
from app.core.exceptions import ConflictError, ForbiddenError
from app.core.logging import get_logger
from app.database.session import get_db
from app.models.tenant import Tenant
from app.models.user import User
from app.services.auth import (
    DUMMY_HASH,
    InvalidTokenError,
    TokenExpiredError,
    create_access_token,
    create_refresh_token,
    decode_refresh_token,
    hash_password,
    password_needs_rehash,
    verify_password,
)

router = APIRouter(prefix="/auth", tags=["auth"])
logger = get_logger(__name__)

_WRONG_CREDENTIALS_MSG = "Invalid email or password."


@router.post(
    "/register",
    response_model=RegisterResponse,
    status_code=status.HTTP_201_CREATED,
    summary="Create a new tenant and its first admin user",
)
async def register(
    body: RegisterRequest,
    db: AsyncSession = Depends(get_db),
) -> RegisterResponse:
    """
    Atomically create a Tenant and its first User (role=admin) in a single
    transaction. Rolls back fully if either insert fails (e.g. duplicate slug
    or email).
    """
    tenant = Tenant(
        id=uuid.uuid4(),
        name=body.tenant_name,
        slug=body.tenant_slug,
        is_active=True,
    )
    user = User(
        id=uuid.uuid4(),
        tenant_id=tenant.id,
        email=body.email,
        hashed_password=hash_password(body.password),
        role="admin",
        is_active=True,
    )

    db.add(tenant)
    db.add(user)
    # Only wrap commit() in the IntegrityError handler.
    # db.refresh() runs AFTER a successful commit; wrapping it too would cause
    # rollback() to be called on already-committed data, returning a false 409.
    try:
        await db.commit()
    except IntegrityError as exc:
        await db.rollback()
        err = str(exc.orig).lower()
        if "slug" in err or "uq_tenants_slug" in err:
            raise ConflictError(f"Tenant slug '{body.tenant_slug}' is already taken.")
        if "email" in err or "uq_users_email" in err:
            raise ConflictError(f"Email '{body.email}' is already registered.")
        raise ConflictError("Registration failed due to a conflict. Please try again.")

    await db.refresh(tenant)
    await db.refresh(user)

    logger.info("tenant_registered", tenant_id=str(tenant.id), slug=tenant.slug)
    return RegisterResponse(
        tenant=TenantResponse.model_validate(tenant),
        user=UserResponse.model_validate(user),
    )


@router.post(
    "/login",
    response_model=TokenResponse,
    summary="Authenticate and receive access + refresh tokens",
)
async def login(
    body: LoginRequest,
    db: AsyncSession = Depends(get_db),
) -> TokenResponse:
    """
    Credential verification uses constant-time Argon2id comparison.
    On failure we always return the same error message regardless of whether the
    email exists — prevents user enumeration.
    """
    result = await db.execute(
        select(User).where(User.email == body.email)
    )
    user: User | None = result.scalar_one_or_none()

    # Constant-time path: always call verify_password even on "not found".
    # DUMMY_HASH is a pre-computed valid Argon2id hash so the full Argon2
    # work is done whether or not the email exists, preventing timing-based
    # user enumeration.
    stored_hash = user.hashed_password if user is not None else DUMMY_HASH
    password_ok = verify_password(body.password, stored_hash)

    if user is None or not password_ok:
        logger.warning("login_failed", email_domain=body.email.split("@")[-1])
        raise ForbiddenError(_WRONG_CREDENTIALS_MSG)

    if not user.is_active:
        raise ForbiddenError(_WRONG_CREDENTIALS_MSG)

    # Verify tenant
    tenant_result = await db.execute(
        select(Tenant).where(Tenant.id == user.tenant_id)
    )
    tenant = tenant_result.scalar_one_or_none()
    if tenant is None or not tenant.is_active:
        raise ForbiddenError(_WRONG_CREDENTIALS_MSG)

    # Update last_login and opportunistically rehash if parameters are outdated.
    user.last_login = datetime.now(timezone.utc)
    if password_needs_rehash(user.hashed_password):
        user.hashed_password = hash_password(body.password)
        logger.info("password_rehashed", user_id=str(user.id))
    await db.commit()

    settings = get_settings()
    access_token = create_access_token(user.id, user.tenant_id, user.role)
    refresh_token = create_refresh_token(user.id, user.tenant_id)

    logger.info("login_success", user_id=str(user.id), tenant_id=str(user.tenant_id))
    return TokenResponse(
        access_token=access_token,
        refresh_token=refresh_token,
        expires_in=settings.ACCESS_TOKEN_EXPIRE_MINUTES * 60,
    )


@router.post(
    "/refresh",
    response_model=AccessTokenResponse,
    summary="Exchange a refresh token for a new access token",
)
async def refresh(
    body: RefreshRequest,
    db: AsyncSession = Depends(get_db),
) -> AccessTokenResponse:
    """
    Validates the refresh token (signature + expiry + type claim), then
    reloads role from DB so revoked role changes take effect immediately.
    """
    payload = decode_refresh_token(body.refresh_token)

    try:
        user_id = uuid.UUID(payload["sub"])
        tenant_id = uuid.UUID(payload["tenant_id"])
    except (KeyError, ValueError):
        raise InvalidTokenError("Refresh token contains invalid claims.")

    result = await db.execute(
        select(User)
        .where(User.id == user_id)
        .where(User.tenant_id == tenant_id)
    )
    user: User | None = result.scalar_one_or_none()

    if user is None or not user.is_active:
        raise InvalidTokenError("User not found or account inactive.")

    tenant_result = await db.execute(
        select(Tenant).where(Tenant.id == tenant_id)
    )
    tenant = tenant_result.scalar_one_or_none()
    if tenant is None or not tenant.is_active:
        raise InvalidTokenError("Tenant inactive or not found.")

    settings = get_settings()
    access_token = create_access_token(user.id, user.tenant_id, user.role)
    return AccessTokenResponse(
        access_token=access_token,
        expires_in=settings.ACCESS_TOKEN_EXPIRE_MINUTES * 60,
    )
