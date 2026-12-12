from __future__ import annotations

from datetime import datetime, timedelta

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence.application_models import Escalation
from ai_seller_core.persistence.models import DialogSession

ESCALATION_CLOSING_TEXT = "Спасибо за обращение!"
OPERATOR_REPLY_IDLE_TIMEOUT_SECONDS = 5 * 60


async def handoff_dialog_to_operator(
    session: AsyncSession,
    *,
    account_id: str,
    project_id: str,
    session_id: str,
    reason: str,
    summary: str,
    occurred_at: datetime,
    operator_accept_timeout_seconds: int = 30,
    operator_search_window_minutes: int = 5,
    after_missed_action: str = "resume_on_unmatched",
    correlation_id: str | None = None,
) -> Escalation:
    if not session.in_transaction():
        raise RuntimeError("Dialog handoff requires an active transaction")

    dialog = await session.scalar(
        select(DialogSession)
        .where(
            DialogSession.project_id == project_id,
            DialogSession.id == session_id,
        )
        .with_for_update()
    )
    if dialog is None:
        raise LookupError("Dialog not found")
    dialog.automation_paused = True
    dialog.automation_resume_at = None

    escalation = await session.scalar(
        select(Escalation)
        .where(
            Escalation.account_id == account_id,
            Escalation.project_id == project_id,
            Escalation.session_id == session_id,
            Escalation.status.in_(("open", "searching")),
        )
        .with_for_update()
    )
    if escalation is None:
        escalation = Escalation(
            account_id=account_id,
            project_id=project_id,
            session_id=session_id,
            reason=reason,
            summary=summary,
            sla_deadline=occurred_at
            + timedelta(minutes=operator_search_window_minutes),
            status="open",
            offer_generation=1,
            offer_timeout_seconds=operator_accept_timeout_seconds,
            after_missed_action=after_missed_action,
        )
        session.add(escalation)
        await session.flush()
        await enqueue_job(
            session,
            project_id=project_id,
            queue="inbound_dialog",
            kind="process_escalation_offer",
            payload={
                "escalation_id": escalation.id,
                "generation": 1,
                "correlation_id": correlation_id or escalation.id,
            },
            idempotency_key=f"escalation-offer:{escalation.id}:1",
            correlation_id=correlation_id or escalation.id,
            available_at=occurred_at,
        )
    return escalation
