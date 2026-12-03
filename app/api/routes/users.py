from __future__ import annotations

from fastapi import APIRouter, Depends

from app.api.dependencies.auth import get_current_active_user
from app.api.schemas.user import UserResponse
from app.models.user import User

router = APIRouter(prefix="/users", tags=["users"])


@router.get(
    "/me",
    response_model=UserResponse,
    summary="Return the authenticated user's profile",
)
async def get_me(
    current_user: User = Depends(get_current_active_user),
) -> UserResponse:
    """
    Returns the caller's own profile.

    The user object is loaded by get_current_user with an explicit
    WHERE tenant_id = :tenant_id predicate, so cross-tenant reads
    are impossible even if a token were forged with a valid signature.
    """
    return UserResponse.model_validate(current_user)
