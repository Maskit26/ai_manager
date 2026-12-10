from __future__ import annotations

from collections.abc import Callable

import httpx
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.dialog.llm_node_executor import LLMNodeExecutor
from ai_seller_core.dialog.scenario_runtime import ScenarioRuntime
from ai_seller_core.jobs.agent_test_chat_handler import (
    build_agent_test_chat_control_handler,
    build_agent_test_chat_handler,
)
from ai_seller_core.jobs.delivery import ChannelSenderRegistry, build_outbox_delivery_handler
from ai_seller_core.jobs.development_handlers import (
    ApiEventDecoder,
    IdentityMessageSanitizer,
)
from ai_seller_core.jobs.dialog_write_handler import build_dialog_write_handler
from ai_seller_core.jobs.escalation_idle_timeout_handler import (
    build_escalation_idle_timeout_handler,
)
from ai_seller_core.jobs.escalation_offer_handler import (
    build_escalation_accept_handler,
    build_escalation_offer_handler,
)
from ai_seller_core.jobs.inbox_handler import build_inbound_event_handler
from ai_seller_core.jobs.max_sender import MaxChannelSender
from ai_seller_core.jobs.worker import JobHandler


def build_production_handlers(
    *,
    worker_id: str,
    lease_seconds: int,
    max_api_client: httpx.AsyncClient,
    session_factory: Callable[[], AsyncSession],
    llm_node_executor: LLMNodeExecutor | None = None,
    llm_node_executor_factory: Callable[
        [dict[str, object]], LLMNodeExecutor
    ] | None = None,
) -> dict[str, JobHandler]:
    def _scenario_runtime(
        _project_id: str,
        _release_id: str,
        release_snapshot: dict[str, object],
    ) -> ScenarioRuntime:
        selected_executor = (
            llm_node_executor_factory(release_snapshot)
            if llm_node_executor_factory is not None
            else llm_node_executor
        )
        return ScenarioRuntime(
            release_snapshot,
            llm_node_executor=selected_executor,
        )

    return {
        "process_inbound_event": build_inbound_event_handler(
            worker_id=worker_id,
            decoder=ApiEventDecoder(),
            sanitizer=IdentityMessageSanitizer(),
            runtime_for_project=_scenario_runtime,
            lease_seconds=lease_seconds,
        ),
        "process_agent_test_chat_message": build_agent_test_chat_handler(
            session_factory=session_factory,
        ),
        "process_agent_test_chat_control": build_agent_test_chat_control_handler(
            session_factory=session_factory,
        ),
        "process_dialog_write": build_dialog_write_handler(
            worker_id=worker_id,
            lease_seconds=lease_seconds,
            session_factory=session_factory,
        ),
        "process_escalation_offer": build_escalation_offer_handler(
            worker_id=worker_id,
            lease_seconds=lease_seconds,
            session_factory=session_factory,
        ),
        "close_escalation_after_operator_idle": build_escalation_idle_timeout_handler(
            worker_id=worker_id,
            lease_seconds=lease_seconds,
            session_factory=session_factory,
        ),
        "process_escalation_accept": build_escalation_accept_handler(
            session_factory=session_factory,
        ),
        "deliver_outbox_message": build_outbox_delivery_handler(
            sender=ChannelSenderRegistry(
                {
                    "max": MaxChannelSender(
                        client=max_api_client,
                        session_factory=session_factory,
                    )
                }
            ),
            session_factory=session_factory,
        ),
    }
