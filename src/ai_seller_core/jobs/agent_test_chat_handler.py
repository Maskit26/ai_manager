import logging
from collections.abc import Awaitable, Callable
from typing import Any

from pydantic import ValidationError
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ai_seller_core.dialog.embedding_provider import EmbeddingProvider
from ai_seller_core.dialog.llm_node_executor import LLMNodeExecutor
from ai_seller_core.dialog.runtime import InboundMessage
from ai_seller_core.dialog.scenario_runtime import ScenarioRuntime
from ai_seller_core.persistence.knowledge_service import (
    get_active_knowledge_settings,
)
from ai_seller_core.persistence.models import (
    AgentDraft,
    AgentTestChatEvent,
    AgentTestMessage,
    AgentTestSession,
)

logger = logging.getLogger(__name__)

SessionFactory = async_sessionmaker[AsyncSession]
JobHandler = Callable[[dict[str, Any]], Awaitable[None]]


def build_agent_test_chat_control_handler(*, session_factory: SessionFactory) -> JobHandler:
    async def process_test_chat_control(payload: dict[str, Any]) -> None:
        action = payload.get("action")
        test_session_id = payload.get("test_session_id")
        if action not in {"restart", "pause", "resume"}:
            raise ValueError("Unsupported test-chat control operation")
        if not isinstance(test_session_id, str):
            raise ValueError("Missing test-session identifier")
        async with session_factory() as session, session.begin():
            test_session = await session.scalar(
                select(AgentTestSession)
                .where(AgentTestSession.id == test_session_id)
                .with_for_update()
            )
            if test_session is None:
                return

            if action == "restart":
                next_run_id = payload.get("next_run_id")
                if not isinstance(next_run_id, str):
                    raise ValueError("Missing next test-chat run identifier")
                await session.execute(
                    delete(AgentTestMessage).where(
                        AgentTestMessage.test_session_id == test_session.id,
                        AgentTestMessage.run_id == test_session.current_run_id,
                    )
                )
                test_session.current_run_id = next_run_id
            elif action == "pause":
                test_session.is_paused = True
            else:
                test_session.is_paused = False

            test_session.last_activity_at = func.now()
            session.add(
                AgentTestChatEvent(
                    test_session_id=test_session.id,
                    event_type="test.session.updated",
                )
            )

    return process_test_chat_control


def build_agent_test_chat_handler(
    *,
    session_factory: SessionFactory,
    llm_node_executor_factory: Callable[[dict[str, object]], LLMNodeExecutor] | None = None,
    embedding_provider_factory: Callable[[str], EmbeddingProvider] | None = None,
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
                session.add(
                    AgentTestChatEvent(
                        test_session_id=test_session.id,
                        event_type="test.session.updated",
                    )
                )
                return
            if draft.revision != expected_draft_revision:
                user_message.status = "failed"
                user_message.failure_code = "draft_revision_changed"
                test_session.last_activity_at = func.now()
                session.add(
                    AgentTestChatEvent(
                        test_session_id=test_session.id,
                        event_type="test.session.updated",
                    )
                )
                return

            previous_messages = (
                await session.scalars(
                    select(AgentTestMessage)
                    .where(
                        AgentTestMessage.test_session_id == test_session_id,
                        AgentTestMessage.run_id == run_id,
                        AgentTestMessage.created_at < user_message.created_at,
                        AgentTestMessage.status == "succeeded",
                    )
                    .order_by(AgentTestMessage.created_at, AgentTestMessage.id)
                )
            ).all()
            history = tuple(
                {"role": message.role, "content": message.content}
                for message in previous_messages
                if message.handoff_preview_reason is None
            )
            previous_assistant = next(
                (message for message in reversed(previous_messages) if message.role == "assistant"),
                None,
            )
            cursor = (
                previous_assistant.llm_cursor
                if previous_assistant is not None
                and previous_assistant.draft_revision == draft.revision
                else None
            )
            try:
                llm_node_executor = (
                    llm_node_executor_factory(draft.config)
                    if llm_node_executor_factory is not None
                    else None
                )
                knowledge_settings = await get_active_knowledge_settings(
                    session,
                    project_id=test_session.project_id,
                )
                embedding_model_id = (
                    knowledge_settings.embedding_model_id
                    if knowledge_settings is not None
                    else None
                )
                embedding_provider = (
                    embedding_provider_factory(embedding_model_id)
                    if embedding_provider_factory is not None and embedding_model_id is not None
                    else None
                )
                runtime = ScenarioRuntime(
                    draft.config,
                    llm_node_executor=llm_node_executor,
                    embedding_provider=embedding_provider,
                    session_factory=session_factory,
                )
                result = await runtime.respond(
                    InboundMessage(
                        project_id=test_session.project_id,
                        session_id=test_session.id,
                        text=user_message.content,
                        correlation_id=(f"test-chat:{test_session.id}:{user_message.id}"),
                        history=history,
                        active_scenario_id=cursor["scenario_id"] if cursor else None,
                        active_node_id=cursor["node_id"] if cursor else None,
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
                session.add(
                    AgentTestChatEvent(
                        test_session_id=test_session.id,
                        event_type="test.session.updated",
                    )
                )
                return

            user_message.status = "succeeded"
            if result.outbound_texts or result.handoff_reason is not None:
                assistant_message = AgentTestMessage(
                    test_session_id=test_session.id,
                    run_id=run_id,
                    role="assistant",
                    content="\n".join(result.outbound_texts),
                    status="succeeded",
                    draft_revision=draft.revision,
                    llm_cursor=(
                        {"scenario_id": result.active_scenario_id, "node_id": result.active_node_id}
                        if result.stage_complete is False
                        and result.active_scenario_id
                        and result.active_node_id
                        and result.handoff_reason is None
                        else None
                    ),
                    handoff_preview_reason=result.handoff_reason,
                    input_tokens=(
                        result.llm_usage.input_tokens if result.llm_usage is not None else None
                    ),
                    output_tokens=(
                        result.llm_usage.output_tokens if result.llm_usage is not None else None
                    ),
                    dancoin_cost=(
                        result.llm_usage.dancoin_cost if result.llm_usage is not None else None
                    ),
                )
                session.add(assistant_message)
                await session.flush()
                session.add(
                    AgentTestChatEvent(
                        test_session_id=test_session.id,
                        event_type="test.message.created",
                        message_id=assistant_message.id,
                    )
                )
            test_session.last_activity_at = func.now()
            session.add(
                AgentTestChatEvent(
                    test_session_id=test_session.id,
                    event_type="test.session.updated",
                )
            )

    return process_test_chat_message
