from collections.abc import Callable
from typing import Any

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.dialog.llm_node_executor import LLMNodeExecutor
from ai_seller_core.dialog.runtime import ModelTurn
from ai_seller_core.dialog.scenario_runtime import ScenarioRuntime
from ai_seller_core.jobs.agent_test_chat_handler import (
    build_agent_test_chat_control_handler,
    build_agent_test_chat_handler,
)
from ai_seller_core.jobs.delivery import (
    ChannelSender,
    ChannelSenderRegistry,
    build_outbox_delivery_handler,
)
from ai_seller_core.jobs.dialog_write_handler import build_dialog_write_handler
from ai_seller_core.jobs.escalation_idle_timeout_handler import (
    build_escalation_idle_timeout_handler,
)
from ai_seller_core.jobs.escalation_offer_handler import (
    build_escalation_accept_handler,
    build_escalation_offer_handler,
)
from ai_seller_core.jobs.inbox_handler import (
    InboundCommand,
    build_inbound_event_handler,
)
from ai_seller_core.jobs.max_sender import MaxChannelSender
from ai_seller_core.jobs.worker import JobHandler
from ai_seller_core.persistence.models import InboxEvent


class ApiEventDecoder:
    def decode(self, event: InboxEvent) -> InboundCommand:
        normalized = event.normalized_event
        try:
            customer_id = normalized["customer_id"]
            external_chat_id = normalized["external_chat_id"]
            text = normalized["text"]
            external_message_id = normalized.get("external_message_id")
        except (AttributeError, KeyError, TypeError) as error:
            raise ValueError("Malformed authenticated dialog event") from error
        if (
            not isinstance(customer_id, str)
            or not isinstance(external_chat_id, str)
            or not isinstance(text, str)
            or (external_message_id is not None and not isinstance(external_message_id, str))
        ):
            raise ValueError("Malformed authenticated dialog event")
        return InboundCommand(
            project_id=event.project_id,
            channel_id=event.channel_id,
            customer_id=customer_id,
            external_chat_id=external_chat_id,
            text=text,
            external_message_id=external_message_id,
        )


class IdentityMessageSanitizer:
    def sanitize(self, text: str) -> str:
        return text


class _DevelopmentProvider:
    async def generate(
        self,
        *,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
    ) -> ModelTurn:
        return ModelTurn(text="Development-mode response.")


class _DevelopmentTools:
    def available_tools(self, *, project_id: str) -> list[dict[str, Any]]:
        return []

    async def execute(self, *, project_id: str, session_id: str, call: Any) -> dict[str, Any]:
        raise RuntimeError("Development worker has no tools configured")


def build_development_handlers(
    *,
    worker_id: str,
    lease_seconds: int,
    session_factory: Callable[[], AsyncSession],
    max_api_client: httpx.AsyncClient | None = None,
    outbox_sender: ChannelSender | None = None,
    llm_node_executor: LLMNodeExecutor | None = None,
    llm_node_executor_factory: Callable[
        [dict[str, object]], LLMNodeExecutor
    ] | None = None,
) -> dict[str, JobHandler]:
    def _development_runtime(
        project_id: str,
        release_id: str,
        release_snapshot: dict[str, object],
        active_embedding_model_id: str | None = None,
    ) -> ScenarioRuntime:
        del project_id, release_id, active_embedding_model_id
        selected_executor = (
            llm_node_executor_factory(release_snapshot)
            if llm_node_executor_factory is not None
            else llm_node_executor
        )
        return ScenarioRuntime(
            release_snapshot,
            llm_node_executor=selected_executor,
        )

    if outbox_sender is None:
        if max_api_client is None:
            raise ValueError("A MAX API client or Outbox sender is required")
        outbox_sender = MaxChannelSender(
            client=max_api_client,
            session_factory=session_factory,
        )
    if not isinstance(outbox_sender, ChannelSenderRegistry):
        outbox_sender = ChannelSenderRegistry({"max": outbox_sender})

    inbound_handler = build_inbound_event_handler(
        worker_id=worker_id,
        decoder=ApiEventDecoder(),
        sanitizer=IdentityMessageSanitizer(),
        runtime_for_project=_development_runtime,
        lease_seconds=lease_seconds,
    )

    process_dialog_write = build_dialog_write_handler(
        worker_id=worker_id,
        lease_seconds=lease_seconds,
        session_factory=session_factory,
    )

    outbox_delivery_handler = build_outbox_delivery_handler(
        sender=outbox_sender,
        session_factory=session_factory,
    )
    escalation_offer_handler = build_escalation_offer_handler(
        worker_id=worker_id,
        lease_seconds=lease_seconds,
        session_factory=session_factory,
    )
    escalation_accept_handler = build_escalation_accept_handler(
        session_factory=session_factory,
    )

    return {
        "process_inbound_event": inbound_handler,
        "process_agent_test_chat_message": build_agent_test_chat_handler(
            session_factory=session_factory,
        ),
        "process_agent_test_chat_control": build_agent_test_chat_control_handler(
            session_factory=session_factory,
        ),
        "process_dialog_write": process_dialog_write,
        "process_escalation_offer": escalation_offer_handler,
        "close_escalation_after_operator_idle": build_escalation_idle_timeout_handler(
            worker_id=worker_id,
            lease_seconds=lease_seconds,
            session_factory=session_factory,
        ),
        "process_escalation_accept": escalation_accept_handler,
        "deliver_outbox_message": outbox_delivery_handler,
    }
