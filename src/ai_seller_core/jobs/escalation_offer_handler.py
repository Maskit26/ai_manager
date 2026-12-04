from __future__ import annotations

from collections.abc import Callable
from datetime import UTC, datetime
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.dialog.session_service import (
    MessageInput,
    OutboundIntent,
    commit_turn,
)
from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.jobs.worker import JobHandler
from ai_seller_core.persistence.application_models import Escalation
from ai_seller_core.persistence.membership_service import advance_escalation_offer
from ai_seller_core.persistence.models import DomainEvent
from ai_seller_core.persistence.session_lease import (
    acquire_session_lease,
)


def build_escalation_offer_handler(
    *,
    worker_id: str,
    lease_seconds: int,
    session_factory: Callable[[], AsyncSession],
) -> JobHandler:
    async def process(payload: dict[str, Any]) -> None:
        escalation_id = payload.get("escalation_id")
        generation = payload.get("generation")
        project_id = payload.get("project_id")
        if (
            not isinstance(escalation_id, str)
            or type(generation) is not int
            or not isinstance(project_id, str)
        ):
            raise ValueError("Escalation offer job payload is invalid")

        now = datetime.now(UTC)
        async with session_factory() as session, session.begin():
            transition = await advance_escalation_offer(
                session,
                escalation_id=escalation_id,
                expected_generation=generation,
                now=now,
            )
            escalation = transition.escalation
            dialog = transition.dialog
            if transition.stale or escalation is None or dialog is None:
                return
            if escalation.project_id != project_id:
                raise ValueError("Escalation offer job project does not match escalation")

            correlation_id = str(payload.get("correlation_id") or escalation.id)
            if transition.next_generation is not None and transition.next_offer_at is not None:
                await enqueue_job(
                    session,
                    project_id=project_id,
                    queue="inbound_dialog",
                    kind="process_escalation_offer",
                    payload={
                        "escalation_id": escalation.id,
                        "generation": transition.next_generation,
                        "correlation_id": correlation_id,
                    },
                    idempotency_key=(
                        f"escalation-offer:{escalation.id}:{transition.next_generation}"
                    ),
                    correlation_id=correlation_id,
                    available_at=transition.next_offer_at,
                )

            if transition.missed:
                session.add(
                    DomainEvent(
                        project_id=project_id,
                        session_id=dialog.id,
                        event_type="escalation.missed",
                        aggregate_type="dialog_session",
                        aggregate_id=dialog.id,
                        tenant_ids={"project_id": project_id},
                        occurred_at=now,
                        schema_version=1,
                        correlation_id=correlation_id,
                        payload={
                            "escalation_id": escalation.id,
                            "reason": escalation.reason,
                            "status": "missed",
                        },
                    )
                )

            if transition.notification is not None:
                lease = await acquire_session_lease(
                    session,
                    project_id=project_id,
                    session_id=dialog.id,
                    owner=worker_id,
                    lease_seconds=lease_seconds,
                )
                if lease is None:
                    raise RuntimeError("Dialog is leased while sending escalation notice")
                notice_kind = "missed" if transition.missed else "searching"
                await commit_turn(
                    session,
                    lease=lease,
                    inbound=None,
                    outbound=(
                        MessageInput(
                            role="assistant",
                            content={"text": transition.notification},
                        ),
                    ),
                    outbox=(
                        OutboundIntent(
                            payload={"text": transition.notification},
                            idempotency_key=f"escalation-notice:{escalation.id}:{notice_kind}",
                            correlation_id=correlation_id,
                        ),
                    ),
                    correlation_id=correlation_id,
                )
    return process


def build_escalation_accept_handler(
    *,
    session_factory: Callable[[], AsyncSession],
) -> JobHandler:
    async def process(payload: dict[str, Any]) -> None:
        escalation_id = payload.get("escalation_id")
        project_id = payload.get("project_id")
        actor_user_id = payload.get("actor_user_id")
        correlation_id = payload.get("correlation_id")
        if (
            not isinstance(escalation_id, str)
            or not isinstance(project_id, str)
            or not isinstance(actor_user_id, str)
            or not isinstance(correlation_id, str)
        ):
            raise ValueError("Escalation acceptance job payload is invalid")

        async with session_factory() as session, session.begin():
            escalation = await session.scalar(
                select(Escalation).where(
                    Escalation.id == escalation_id,
                    Escalation.project_id == project_id,
                    Escalation.offer_accepted_at.is_not(None),
                )
            )
            if escalation is None:
                return
            existing_event = await session.scalar(
                select(DomainEvent.id).where(
                    DomainEvent.project_id == project_id,
                    DomainEvent.session_id == escalation.session_id,
                    DomainEvent.event_type == "escalation.accepted",
                    DomainEvent.correlation_id == correlation_id,
                )
            )
            if existing_event is None:
                session.add(
                    DomainEvent(
                        project_id=project_id,
                        session_id=escalation.session_id,
                        event_type="escalation.accepted",
                        aggregate_type="dialog_session",
                        aggregate_id=escalation.session_id,
                        tenant_ids={"project_id": project_id},
                        occurred_at=escalation.offer_accepted_at,
                        schema_version=1,
                        correlation_id=correlation_id,
                        payload={
                            "escalation_id": escalation.id,
                            "user_id": actor_user_id,
                            "status": "accepted",
                        },
                    )
                )

    return process
