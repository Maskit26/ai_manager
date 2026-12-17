"""Trusted execution identity inherited by a job task, never supplied in its payload."""

from contextvars import ContextVar
from dataclasses import dataclass


@dataclass(frozen=True)
class JobExecution:
    id: str
    owner: str
    attempt: int


job_execution: ContextVar[JobExecution | None] = ContextVar("job_execution", default=None)


async def require_job_lease(session, *, project_id, context, lock=True):
    """Check trusted owner/attempt against DB time; lock only for a commit fence."""
    from sqlalchemy import func, select

    from ai_seller_core.persistence.models import BackgroundJob

    query = select(BackgroundJob).where(
        BackgroundJob.project_id == project_id, BackgroundJob.id == context.id
    )
    if lock:
        query = query.with_for_update()
    job = await session.scalar(query.execution_options(populate_existing=True))
    now = await session.scalar(select(func.clock_timestamp()))
    if (
        job is None
        or job.status != "processing"
        or job.lease_owner != context.owner
        or job.attempts != context.attempt
        or job.lease_until <= now
    ):
        raise RuntimeError("Job execution lease lost")
    return job
