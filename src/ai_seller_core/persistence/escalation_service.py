from __future__ import annotations

from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.persistence.application_models import Escalation
from ai_seller_core.persistence.membership_service import (
    assign_open_escalation_to_first_free_operator,
)


async def handoff_dialog_to_operator(
    session: AsyncSession,
    *,
    account_id: str,
    project_id: str,
    session_id: str,
    reason: str,
    summary: str,
    occurred_at: datetime,
) -> Escalation:
    if not session.in_transaction():
        raise RuntimeError("Dialog handoff requires an active transaction")

    escalation = await session.scalar(
        select(Escalation)
        .where(
            Escalation.account_id == account_id,
            Escalation.project_id == project_id,
            Escalation.session_id == session_id,
            Escalation.status == "open",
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
            sla_deadline=occurred_at,
            status="open",
        )
        session.add(escalation)
        await session.flush()

    await assign_open_escalation_to_first_free_operator(
        session,
        account_id=account_id,
        project_id=project_id,
        session_id=session_id,
    )
    return escalation
