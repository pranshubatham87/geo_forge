"""
Replay job CRUD service.

Security invariants:
  - tenant_id is always taken from current_user.tenant_id, never from the request body.
  - All queries include WHERE tenant_id = :tenant_id.
"""
from __future__ import annotations

import uuid
from typing import Optional

from sqlalchemy import func, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from app.api.schemas.replay import (
    ReplayJobCreateRequest,
    ReplayJobListResponse,
    ReplayJobResponse,
)
from app.core.logging import get_logger
from app.models.replay import ReplayJob
from app.models.user import User

logger = get_logger(__name__)


def _to_response(job: ReplayJob) -> ReplayJobResponse:
    return ReplayJobResponse(
        id=job.id,
        tenant_id=job.tenant_id,
        created_by=job.created_by,
        stream_id=job.stream_id,
        source_start=job.source_start,
        source_end=job.source_end,
        status=job.status,
        events_processed=job.events_processed,
        events_total=job.events_total,
        error_message=job.error_message,
        started_at=job.started_at,
        completed_at=job.completed_at,
        last_checkpoint_at=job.last_checkpoint_at,
        created_at=job.created_at,
    )


async def create_replay_job(
    request: ReplayJobCreateRequest,
    current_user: User,
    db: AsyncSession,
) -> ReplayJobResponse:
    """Create a new replay job for the current tenant."""
    job = ReplayJob(
        id=uuid.uuid4(),
        tenant_id=current_user.tenant_id,
        created_by=current_user.id,
        stream_id=request.stream_id,
        source_start=request.source_start,
        source_end=request.source_end,
        status="PENDING",
        events_processed=0,
    )
    db.add(job)
    await db.commit()
    await db.refresh(job)

    logger.info(
        "replay_job_created",
        job_id=str(job.id),
        tenant_id=str(job.tenant_id),
        stream_id=job.stream_id,
    )
    return _to_response(job)


async def get_replay_job(
    job_id: uuid.UUID,
    tenant_id: uuid.UUID,
    db: AsyncSession,
) -> Optional[ReplayJobResponse]:
    """Return a single replay job, scoped to tenant. Returns None if not found."""
    result = await db.execute(
        select(ReplayJob)
        .where(ReplayJob.id == job_id)
        .where(ReplayJob.tenant_id == tenant_id)
    )
    job = result.scalar_one_or_none()
    return _to_response(job) if job is not None else None


async def list_replay_jobs(
    tenant_id: uuid.UUID,
    db: AsyncSession,
    *,
    limit: int = 50,
    offset: int = 0,
) -> ReplayJobListResponse:
    """List replay jobs for the tenant, most recent first."""
    count_result = await db.execute(
        select(func.count(ReplayJob.id)).where(ReplayJob.tenant_id == tenant_id)
    )
    total = count_result.scalar_one()

    rows_result = await db.execute(
        select(ReplayJob)
        .where(ReplayJob.tenant_id == tenant_id)
        .order_by(ReplayJob.created_at.desc())
        .limit(limit)
        .offset(offset)
    )
    jobs = rows_result.scalars().all()

    return ReplayJobListResponse(
        items=[_to_response(j) for j in jobs],
        total=total,
        limit=limit,
        offset=offset,
    )


async def cancel_replay_job(
    job_id: uuid.UUID,
    tenant_id: uuid.UUID,
    db: AsyncSession,
) -> Optional[ReplayJobResponse]:
    """
    Cancel a PENDING or RUNNING replay job by marking it INTERRUPTED.

    Returns None if the job is not found or is already in a terminal state
    (COMPLETED, FAILED, INTERRUPTED).
    """
    result = await db.execute(
        select(ReplayJob)
        .where(ReplayJob.id == job_id)
        .where(ReplayJob.tenant_id == tenant_id)
    )
    job = result.scalar_one_or_none()
    if job is None:
        return None

    if job.status not in ("PENDING", "RUNNING"):
        return None

    job.status = "INTERRUPTED"
    await db.commit()
    await db.refresh(job)

    logger.info(
        "replay_job_cancelled",
        job_id=str(job_id),
        tenant_id=str(tenant_id),
    )
    return _to_response(job)
