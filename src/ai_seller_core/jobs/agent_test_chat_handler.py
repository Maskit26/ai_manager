import logging
from collections.abc import Awaitable, Callable
from typing import Any

from pydantic import ValidationError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.dialog.runtime import InboundMessage
from ai_seller_core.dialog.scenario_runtime import ScenarioRuntime
from ai_seller_core.persistence.models import (
    AgentDraft,
    AgentTestMessage,
    AgentTestSession,
)

logger = logging.getLogger(__name__)

SessionFactory = Callable[[], AsyncSession]
JobHandler = Callable[[dict[str, Any]], Awaitable[None]]


def build_agent_test_chat_handler(
    *, session_factory: SessionFactory
) -> JobHandler:
    async def process_test_chat_message(payload: dict[str, Any]) -> None:
        test_session_id = str(payload["test_session_id"])
        message_id = str(payload["message_id"])
        run_id = str(payload["run_id"])
        expected_draft_revision = int(payload["draft_revision"])

        async with session_factory() as session, session.begin():
            test_session = await session.scalar(
                select(AgentTestSession)
                .where(AgentTestSession.id == test_session_id)
                .with_for_update()
            )
            if test_session is None:
                return

            user_message = await session.scalar(
                select(AgentTestMessage)
                .where(
                    AgentTestMessage.id == message_id,
                    AgentTestMessage.test_session_id == test_session_id,
                    AgentTestMessage.run_id == run_id,
                    AgentTestMessage.role == "user",
                )
                .with_for_update()
            )
            if user_message is None or user_message.status != "pending":
                return
            if test_session.current_run_id != run_id:
                user_message.status = "failed"
                user_message.failure_code = "run_id_changed"
                return

            draft = await session.scalar(
                select(AgentDraft).where(
                    AgentDraft.project_id == test_session.project_id,
                    AgentDraft.agent_id == test_session.agent_id,
                )
            )
            if draft is None:
                user_message.status = "failed"
                user_message.failure_code = "agent_draft_not_found"
                return
            if draft.revision != expected_draft_revision:
                user_message.status = "failed"
                user_message.failure_code = "draft_revision_changed"
                test_session.last_activity_at = func.now()
                return

            previous_messages = (
                await session.scalars(
                    select(AgentTestMessage)
                    .where(
                        AgentTestMessage.test_session_id == test_session_id,
                        AgentTestMessage.run_id == run_id,
                        AgentTestMessage.created_at < user_message.created_at,
                        AgentTestMessage.status == "succeeded",
                        AgentTestMessage.handoff_preview_reason.is_(None),
                    )
                    .order_by(AgentTestMessage.created_at, AgentTestMessage.id)
                )
            ).all()
            history = tuple(
                {"role": message.role, "content": message.content}
                for message in previous_messages
            )
            try:
                runtime = ScenarioRuntime(draft.config)
                result = await runtime.respond(
                    InboundMessage(
                        project_id=test_session.project_id,
                        session_id=test_session.id,
                        text=user_message.content,
                        correlation_id=user_message.id,
                        history=history,
                    )
                )
            except (ValidationError, ValueError, RuntimeError):
                logger.exception(
                    "Agent test-chat scenario execution failed",
                    extra={
                        "test_session_id": test_session.id,
                        "message_id": user_message.id,
                    },
                )
                user_message.status = "failed"
                user_message.failure_code = "scenario_runtime_failed"
                test_session.last_activity_at = func.now()
                return

            user_message.status = "succeeded"
            if result.outbound_texts or result.handoff_reason is not None:
                session.add(
                    AgentTestMessage(
                        test_session_id=test_session.id,
                        run_id=run_id,
                        role="assistant",
                        content="\n".join(result.outbound_texts),
                        status="succeeded",
                        draft_revision=draft.revision,
                        handoff_preview_reason=result.handoff_reason,
                    )
                )
            test_session.last_activity_at = func.now()

    return process_test_chat_message
