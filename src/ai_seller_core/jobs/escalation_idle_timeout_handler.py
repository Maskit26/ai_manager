from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import uuid4

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.dialog.session_service import (
    MessageInput,
    OutboundIntent,
    commit_turn,
)
from ai_seller_core.jobs.worker import JobHandler
from ai_seller_core.persistence.application_models import Escalation
from ai_seller_core.persistence.escalation_service import (
    ESCALATION_CLOSING_TEXT,
)
from ai_seller_core.persistence.membership_service import (
    _lock_account,
    _lock_dialog_session,
    resolve_open_escalation,
)
from ai_seller_core.persistence.models import ChatMessage
from ai_seller_core.persistence.session_lease import acquire_session_lease


def build_escalation_idle_timeout_handler(
    *,
    worker_id: str,
    lease_seconds: int,
    session_factory: Callable[[], AsyncSession],
) -> JobHandler:
    async def close_escalation_after_operator_idle(payload: dict[str, Any]) -> None:
        account_id = payload.get("account_id")
        project_id = payload.get("project_id")
        dialog_id = payload.get("dialog_id")
        escalation_id = payload.get("escalation_id")
        operator_message_id = payload.get("operator_message_id")
        assignee_membership_id = payload.get("assignee_membership_id")
        if not all(
            isinstance(value, str) and value
            for value in (
                account_id,
                project_id,
                dialog_id,
                escalation_id,
                operator_message_id,
                assignee_membership_id,
            )
        ):
            raise ValueError("Malformed escalation idle timeout job")

        async with session_factory() as session, session.begin():
            await _lock_account(session, account_id)
            dialog = await _lock_dialog_session(
                session,
                account_id=account_id,
                project_id=project_id,
                session_id=dialog_id,
            )
            escalation = await session.scalar(
                select(Escalation)
                .where(
                    Escalation.id == escalation_id,
                    Escalation.account_id == account_id,
                    Escalation.project_id == project_id,
                    Escalation.session_id == dialog_id,
                )
                .with_for_update()
            )
            if (
                escalation is None
                or escalation.status not in {"open", "searching", "missed"}
                or escalation.assignee_membership_id != assignee_membership_id
                or dialog.state != "active"
                or not dialog.automation_paused
            ):
                return

            operator_message = await session.scalar(
                select(ChatMessage).where(
                    ChatMessage.id == operator_message_id,
                    ChatMessage.project_id == project_id,
                    ChatMessage.session_id == dialog_id,
                    ChatMessage.role == "operator",
                )
            )
            if operator_message is None:
                return

            latest_operator_message_id = await session.scalar(
                select(ChatMessage.id)
                .where(
                    ChatMessage.project_id == project_id,
                    ChatMessage.session_id == dialog_id,
                    ChatMessage.role == "operator",
                )
                .order_by(ChatMessage.created_at.desc(), ChatMessage.id.desc())
                .limit(1)
            )
            if latest_operator_message_id != operator_message_id:
                return

            customer_reply_id = await session.scalar(
                select(ChatMessage.id)
                .where(
                    ChatMessage.project_id == project_id,
                    ChatMessage.session_id == dialog_id,
                    ChatMessage.role == "user",
                    ChatMessage.created_at > operator_message.created_at,
                )
                .limit(1)
            )
            if customer_reply_id is not None:
                return

            lease = await acquire_session_lease(
                session,
                project_id=project_id,
                session_id=dialog_id,
                owner=worker_id,
                lease_seconds=lease_seconds,
            )
            if lease is None:
                raise RuntimeError("Dialog session is currently leased")

            await resolve_open_escalation(
                session,
                account_id=account_id,
                actor_user_id=None,
                escalation_id=escalation_id,
                system_actor="operator_reply_idle_timeout",
            )
            dialog.automation_paused = False
            dialog.automation_resume_at = None
            correlation_id = str(uuid4())
            await commit_turn(
                session,
                lease=lease,
                inbound=None,
                outbound=(
                    MessageInput(
                        role="system",
                        content={"text": ESCALATION_CLOSING_TEXT, "author_id": "system"},
                    ),
                ),
                outbox=(
                    OutboundIntent(
                        payload={"text": ESCALATION_CLOSING_TEXT},
                        idempotency_key=f"escalation-auto-finish:{escalation_id}",
                        correlation_id=correlation_id,
                    ),
                ),
                correlation_id=correlation_id,
            )

    return close_escalation_after_operator_idle
