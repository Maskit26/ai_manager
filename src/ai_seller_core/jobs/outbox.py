from datetime import datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence.idempotency_service import IdempotencyConflictError
from ai_seller_core.persistence.models import BackgroundJob, OutboxMessage
from ai_seller_core.persistence.safe_json import redact_sensitive_data
from ai_seller_core.persistence.session_lease import SessionLease, assert_current_fence


async def enqueue_outbound_message(
    session: AsyncSession,
    *,
    project_id: str,
    channel_id: str,
    session_id: str,
    chat_message_id: str | None = None,
    payload: dict[str, Any],
    idempotency_key: str,
    correlation_id: str,
    deadline_at: datetime | None = None,
    available_at: datetime | None = None,
    message_kind: str = "outbound_message",
    lease: SessionLease,
) -> OutboxMessage:
    """Write delivery intent and its durable job in the caller's transaction."""
    await assert_current_fence(session, lease=lease)
    statement = (
        insert(OutboxMessage)
        .values(
            project_id=project_id,
            channel_id=channel_id,
            session_id=session_id,
            chat_message_id=chat_message_id,
            kind=message_kind,
            destination=channel_id,
            aggregate_id=session_id,
            payload=payload,
            idempotency_key=idempotency_key,
            deadline_at=deadline_at,
        )
        .on_conflict_do_nothing(constraint="uq_outbox_project_idempotency")
        .returning(OutboxMessage.id)
    )
    message_id = (await session.execute(statement)).scalar_one_or_none()
    if message_id is None:
        existing_message = await session.scalar(
            select(OutboxMessage)
            .where(
                OutboxMessage.project_id == project_id,
                OutboxMessage.idempotency_key == idempotency_key,
            )
            .with_for_update()
        )
        if existing_message is None:
            raise RuntimeError("Idempotency conflict without an existing outbox message")
        if (
            existing_message.channel_id != channel_id
            or existing_message.session_id != session_id
            or existing_message.chat_message_id != chat_message_id
            or existing_message.kind != message_kind
            or existing_message.destination != channel_id
            or existing_message.aggregate_id != session_id
            or existing_message.deadline_at != deadline_at
            or existing_message.payload != redact_sensitive_data(payload)
        ):
            raise IdempotencyConflictError(
                "Idempotency key was reused with different outbox message data"
            )
        return existing_message

    message = await session.scalar(
        select(OutboxMessage).where(OutboxMessage.id == message_id)
    )
    if message is None:
        raise RuntimeError("Inserted outbox message could not be loaded")
    await enqueue_job(
        session,
        project_id=project_id,
        queue="outbound_delivery",
        kind="deliver_outbox_message",
        payload={"outbox_id": message.id, "project_id": project_id},
        idempotency_key=f"outbox:{idempotency_key}",
        correlation_id=correlation_id,
        available_at=available_at,
    )
    return message


async def enqueue_outbound_message_with_job(
    session: AsyncSession,
    *,
    project_id: str,
    channel_id: str,
    session_id: str,
    chat_message_id: str | None = None,
    payload: dict[str, Any],
    idempotency_key: str,
    correlation_id: str,
    deadline_at: datetime | None = None,
    available_at: datetime | None = None,
    message_kind: str = "outbound_message",
    lease: SessionLease,
) -> tuple[OutboxMessage, str]:
    message = await enqueue_outbound_message(
        session,
        project_id=project_id,
        channel_id=channel_id,
        session_id=session_id,
        chat_message_id=chat_message_id,
        payload=payload,
        idempotency_key=idempotency_key,
        correlation_id=correlation_id,
        deadline_at=deadline_at,
        available_at=available_at,
        message_kind=message_kind,
        lease=lease,
    )
    job = await session.scalar(
        select(BackgroundJob).where(
            BackgroundJob.project_id == project_id,
            BackgroundJob.kind == "deliver_outbox_message",
            BackgroundJob.idempotency_key == f"outbox:{idempotency_key}",
        )
    )
    if job is None:
        raise RuntimeError("Outbox delivery job could not be loaded")
    return message, job.id
