from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import case, or_, select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.persistence.idempotency_service import IdempotencyConflictError
from ai_seller_core.persistence.models import BackgroundJob
from ai_seller_core.persistence.safe_json import redact_sensitive_data


async def claim_job(
    session: AsyncSession,
    *,
    queue: str | tuple[str, ...],
    worker_id: str,
    lease_seconds: int,
) -> BackgroundJob | None:
    now = datetime.now(UTC)
    queues = (queue,) if isinstance(queue, str) else tuple(queue)
    if not queues or any(not name for name in queues) or len(set(queues)) != len(queues):
        raise ValueError("Job queues must be nonempty and unique")
    queue_order = (
        [case({name: rank for rank, name in enumerate(queues)}, value=BackgroundJob.queue)]
        if len(queues) > 1
        else []
    )
    statement = (
        select(BackgroundJob)
        .where(
            BackgroundJob.queue.in_(queues)
            if len(queues) > 1
            else BackgroundJob.queue == queues[0],
            BackgroundJob.available_at <= now,
            or_(
                BackgroundJob.status.in_(("pending", "retrying")),
                (BackgroundJob.status == "processing") & (BackgroundJob.lease_until < now),
            ),
        )
        .order_by(
            *queue_order,
            BackgroundJob.available_at,
            BackgroundJob.priority.desc(),
            BackgroundJob.created_at,
        )
        .limit(1)
        .with_for_update(skip_locked=True)
    )
    job = await session.scalar(statement)
    if job is None:
        return None

    job.status = "processing"
    job.lease_owner = worker_id
    job.lease_until = now + timedelta(seconds=lease_seconds)
    job.attempts += 1
    await session.flush()
    return job


async def enqueue_job(
    session: AsyncSession,
    *,
    project_id: str,
    queue: str,
    kind: str,
    payload: dict[str, Any],
    idempotency_key: str,
    correlation_id: str,
    priority: int = 0,
    available_at: datetime | None = None,
) -> BackgroundJob:
    if "project_id" in payload and payload["project_id"] != project_id:
        raise ValueError("Job payload project_id must match the job project_id")
    job_payload = {**payload, "project_id": project_id}
    values = {
        "project_id": project_id,
        "queue": queue,
        "kind": kind,
        "payload": job_payload,
        "idempotency_key": idempotency_key,
        "correlation_id": correlation_id,
        "priority": priority,
    }
    if available_at is not None:
        values["available_at"] = available_at
    statement = (
        insert(BackgroundJob)
        .values(**values)
        .on_conflict_do_nothing(constraint="uq_background_jobs_project_idempotency")
        .returning(BackgroundJob.id)
    )
    job_id = (await session.execute(statement)).scalar_one_or_none()
    if job_id is not None:
        job = await session.scalar(select(BackgroundJob).where(BackgroundJob.id == job_id))
        if job is None:
            raise RuntimeError("Inserted background job could not be loaded")
        return job

    existing_job = await session.scalar(
        select(BackgroundJob)
        .where(
            BackgroundJob.project_id == project_id,
            BackgroundJob.idempotency_key == idempotency_key,
        )
        .with_for_update()
    )
    if existing_job is None:
        raise RuntimeError("Idempotency conflict without an existing background job")
    if (
        existing_job.queue != queue
        or existing_job.kind != kind
        or existing_job.priority != priority
        or (available_at is not None and existing_job.available_at != available_at)
        or existing_job.payload != redact_sensitive_data(job_payload)
    ):
        raise IdempotencyConflictError(
            "Idempotency key was reused with different background job data"
        )
    return existing_job
