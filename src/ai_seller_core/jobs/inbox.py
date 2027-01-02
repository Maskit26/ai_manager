from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.dialog.settings import DialogSettingsV1
from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence.dialog_settings_service import get_active_dialog_settings
from ai_seller_core.persistence.models import BackgroundJob, InboxEvent


@dataclass(frozen=True)
class IngestResult:
    event_id: str | None
    duplicate: bool


async def ingest_channel_event(
    session: AsyncSession,
    *,
    project_id: str,
    channel_id: str,
    provider_event_id: str,
    event_type: str,
    normalized_event: dict[str, Any],
    correlation_id: str,
) -> IngestResult:
    """Persist the normalized event and its job atomically before webhook ACK."""
    normalized_event = {
        key: value
        for key, value in normalized_event.items()
        if key not in {"customer_collection", "customer_pending", "customer_cursor"}
    }
    from ai_seller_core.persistence.customer_service import protect_lead_action_event

    normalized_event = {
        key: value for key, value in normalized_event.items() if key != "lead_receipt"
    }
    normalized_event = protect_lead_action_event(normalized_event, event_type=event_type)
    statement = (
        insert(InboxEvent)
        .values(
            project_id=project_id,
            channel_id=channel_id,
            provider_event_id=provider_event_id,
            event_type=event_type,
            normalized_event=normalized_event,
            status="queued",
            correlation_id=correlation_id,
        )
        .on_conflict_do_nothing(constraint="uq_inbox_project_channel_event")
        .returning(InboxEvent.id)
    )
    event_id = await session.scalar(statement)
    if event_id is None:
        event_id = await session.scalar(
            select(InboxEvent.id).where(
                InboxEvent.project_id == project_id,
                InboxEvent.channel_id == channel_id,
                InboxEvent.provider_event_id == provider_event_id,
            )
        )
        return IngestResult(event_id=event_id, duplicate=True)

    if event_type in {"message", "callback"}:
        available_at = None
        external_chat_id = normalized_event.get("external_chat_id")
        if event_type == "message" and isinstance(external_chat_id, str):
            settings_record = await get_active_dialog_settings(
                session,
                project_id=project_id,
            )
            dialog_settings = DialogSettingsV1.model_validate(settings_record.settings)
            if dialog_settings.inbound_buffer.enabled:
                available_at = datetime.now(UTC) + timedelta(
                    seconds=dialog_settings.inbound_buffer.quiet_period_seconds
                )
                pending_jobs = await session.scalars(
                    select(BackgroundJob)
                    .join(
                        InboxEvent,
                        InboxEvent.id == BackgroundJob.payload["inbox_event_id"].as_string(),
                    )
                    .where(
                        BackgroundJob.project_id == project_id,
                        BackgroundJob.kind == "process_inbound_event",
                        BackgroundJob.status == "pending",
                        InboxEvent.project_id == project_id,
                        InboxEvent.channel_id == channel_id,
                        InboxEvent.event_type == "message",
                        InboxEvent.normalized_event["external_chat_id"].as_string()
                        == external_chat_id,
                    )
                    .with_for_update()
                )
                for pending_job in pending_jobs:
                    pending_job.available_at = available_at
        await enqueue_job(
            session,
            project_id=project_id,
            queue="inbound_dialog",
            kind="process_inbound_event",
            payload={"inbox_event_id": event_id, "project_id": project_id},
            idempotency_key=f"inbox:{event_id}",
            correlation_id=correlation_id,
            available_at=available_at,
        )
    return IngestResult(event_id=event_id, duplicate=False)
