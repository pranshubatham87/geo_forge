"""
Replay API routes.

POST   /v1/replay            — create a replay job (write role)
GET    /v1/replay            — list replay jobs (read_only role)
GET    /v1/replay/{job_id}   — get a replay job (read_only role)
DELETE /v1/replay/{job_id}   — cancel a replay job (write role)
"""
from __future__ import annotations

import uuid

from fastapi import APIRouter, Depends, HTTPException
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.dependencies.auth import get_current_user, require_role
from app.api.schemas.replay import (
    ReplayJobCreateRequest,
    ReplayJobListResponse,
    ReplayJobResponse,
)
from app.database.session import get_db
from app.models.user import User
from app.services.replay import (
    cancel_replay_job,
    create_replay_job,
    get_replay_job,
    list_replay_jobs,
)

router = APIRouter(prefix="/v1/replay", tags=["replay"])

_write = require_role("write")
_read_only = require_role("read_only")


@router.post(
    "",
    response_model=ReplayJobResponse,
    status_code=201,
    summary="Create a replay job",
)
async def create_replay_job_endpoint(
    request: ReplayJobCreateRequest,
    current_user: User = Depends(_write),
    db: AsyncSession = Depends(get_db),
) -> ReplayJobResponse:
    return await create_replay_job(request, current_user, db)


@router.get(
    "",
    response_model=ReplayJobListResponse,
    summary="List replay jobs",
)
async def list_replay_jobs_endpoint(
    limit: int = 50,
    offset: int = 0,
    current_user: User = Depends(_read_only),
    db: AsyncSession = Depends(get_db),
) -> ReplayJobListResponse:
    return await list_replay_jobs(current_user.tenant_id, db, limit=limit, offset=offset)


@router.get(
    "/{job_id}",
    response_model=ReplayJobResponse,
    summary="Get a replay job",
)
async def get_replay_job_endpoint(
    job_id: uuid.UUID,
    current_user: User = Depends(_read_only),
    db: AsyncSession = Depends(get_db),
) -> ReplayJobResponse:
    result = await get_replay_job(job_id, current_user.tenant_id, db)
    if result is None:
        raise HTTPException(status_code=404, detail="Replay job not found.")
    return result


@router.delete(
    "/{job_id}",
    response_model=ReplayJobResponse,
    summary="Cancel a replay job",
)
async def cancel_replay_job_endpoint(
    job_id: uuid.UUID,
    current_user: User = Depends(_write),
    db: AsyncSession = Depends(get_db),
) -> ReplayJobResponse:
    result = await cancel_replay_job(job_id, current_user.tenant_id, db)
    if result is None:
        raise HTTPException(
            status_code=404,
            detail="Replay job not found or already in a terminal state.",
        )
    return result
