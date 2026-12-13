from __future__ import annotations

from collections.abc import Callable

import httpx
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ai_seller_core.dialog.embedding_provider import EmbeddingProvider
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
from ai_seller_core.jobs.knowledge_reindex import build_knowledge_reindex_handler
from ai_seller_core.jobs.max_sender import MaxChannelSender
from ai_seller_core.jobs.worker import JobHandler
from ai_seller_core.persistence.project_deletion import QdrantProjectVectorStore


def build_production_handlers(
    *,
    worker_id: str,
    lease_seconds: int,
    max_api_client: httpx.AsyncClient,
    session_factory: async_sessionmaker[AsyncSession],
    llm_node_executor: LLMNodeExecutor | None = None,
    llm_node_executor_factory: Callable[
        [dict[str, object]], LLMNodeExecutor
    ] | None = None,
    embedding_provider_factory: Callable[[str], EmbeddingProvider] | None = None,
    knowledge_vector_store: QdrantProjectVectorStore | None = None,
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
        embedding_provider = None
        if _release_requires_semantic_embeddings(release_snapshot):
            if embedding_provider_factory is None:
                raise RuntimeError(
                    "Semantic scenario matching requires a configured embedding provider"
                )
            embedding_model_id = release_snapshot.get("embedding_model_id")
            if not isinstance(embedding_model_id, str) or not embedding_model_id:
                raise RuntimeError(
                    "Published release does not include its embedding model"
                )
            embedding_provider = embedding_provider_factory(embedding_model_id)
            raw_price_versions = release_snapshot.get("model_price_versions")
            if (
                isinstance(raw_price_versions, dict)
                and embedding_provider.model_id not in raw_price_versions
            ):
                raise RuntimeError(
                    "Published release does not include its configured embedding model"
                )
        return ScenarioRuntime(
            release_snapshot,
            llm_node_executor=selected_executor,
            embedding_provider=embedding_provider,
            session_factory=session_factory,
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
            llm_node_executor_factory=llm_node_executor_factory,
            embedding_provider_factory=embedding_provider_factory,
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
        "reindex_knowledge": build_knowledge_reindex_handler(
            session_factory=session_factory,
            embedding_provider_factory=embedding_provider_factory,
            vector_store=knowledge_vector_store,
        ),
    }


def _release_requires_semantic_embeddings(release_snapshot: dict[str, object]) -> bool:
    scenario_graph = release_snapshot.get("scenario_graph")
    scenarios = scenario_graph.get("scenarios") if isinstance(scenario_graph, dict) else None
    if not isinstance(scenarios, list):
        return False
    for scenario in scenarios:
        nodes = scenario.get("nodes") if isinstance(scenario, dict) else None
        if not isinstance(nodes, list):
            continue
        for node in nodes:
            conditions = node.get("conditions") if isinstance(node, dict) else None
            if not isinstance(conditions, list):
                continue
            if any(
                isinstance(condition, dict)
                and condition.get("match_type") == "semantic"
                for condition in conditions
            ):
                return True
    return False
