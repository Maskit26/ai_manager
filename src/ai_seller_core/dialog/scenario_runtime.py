from __future__ import annotations

import hashlib
import json
import logging
import random
from collections.abc import Mapping
from math import isfinite, sqrt
from typing import TypedDict

from langgraph.graph import END, START, StateGraph
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ai_seller_core.dialog.embedding_provider import EmbeddingProvider
from ai_seller_core.dialog.llm_node_executor import (
    LLMNodeExecutionError,
    LLMNodeExecutor,
    to_variable_updates,
)
from ai_seller_core.dialog.provider_service import run_billed_embedding_call
from ai_seller_core.dialog.retrieval import retrieval_response
from ai_seller_core.dialog.runtime import (
    DialogRuntimeResult,
    DialogVariableUpdate,
    InboundMessage,
    LLMUsage,
    aggregate_llm_usage,
)
from ai_seller_core.dialog.safety_policy import (
    CUSTOMER_COLLECTION_COMPLETED_INSTRUCTIONS,
    CUSTOMER_COLLECTION_SKIPPED_INSTRUCTIONS,
)
from ai_seller_core.persistence.safe_json import project_ai_history, project_ai_variables
from ai_seller_core.scenarios.config import (
    ActionNode,
    ConditionNode,
    EndNode,
    LlmNode,
    ResponseSettings,
    Scenario,
    ScenarioEdge,
    ScenarioNode,
    SkillDefinition,
    validate_scenario_graph,
)


class _ScenarioState(TypedDict, total=False):
    event_text: str
    outbound_texts: list[str]
    condition_matched: bool
    history: tuple[dict[str, object], ...]
    variables: dict[str, object]
    llm_outcome: str
    stage_complete: bool
    active_scenario_id: str
    active_node_id: str
    variable_updates: tuple[DialogVariableUpdate, ...]
    llm_usages: tuple[LLMUsage, ...]
    project_currency: str | None
    dialog_settings: dict[str, object]
    project_id: str
    session_id: str
    correlation_id: str
    customer_collection_ready: bool
    customer_collection_skipped: bool


def _history_token_limit(settings: dict[str, object]) -> int | None:
    history = settings.get("history")
    if not isinstance(history, dict):
        return None
    limit = history.get("max_tokens")
    if isinstance(limit, int) and not isinstance(limit, bool):
        return limit
    return None


class ScenarioRuntime:
    def __init__(
        self,
        release_snapshot: dict[str, object],
        *,
        llm_node_executor: LLMNodeExecutor | None = None,
        embedding_provider: EmbeddingProvider | None = None,
        session_factory: async_sessionmaker[AsyncSession] | None = None,
    ) -> None:
        scenario_graph = release_snapshot.get("scenario_graph")
        graph = validate_scenario_graph(scenario_graph)
        response_settings = release_snapshot.get("response_settings")
        settings = ResponseSettings.model_validate(response_settings)
        if settings.unmatched_action != "handoff_to_operator":
            raise ValueError("Unsupported scenario unmatched_action")
        raw_skills = release_snapshot.get("skills", [])
        if not isinstance(raw_skills, list):
            raise ValueError("Agent release skills must be a list")
        skills = tuple(SkillDefinition.model_validate(skill) for skill in raw_skills)
        raw_prompt = release_snapshot.get("prompt", {})
        if not isinstance(raw_prompt, dict):
            raise ValueError("Agent release prompt must be an object")
        agent_prompt = raw_prompt.get("text")
        if agent_prompt is not None and not isinstance(agent_prompt, str):
            raise ValueError("Agent release prompt.text must be a string")
        raw_tone = release_snapshot.get("tone", {})
        if not isinstance(raw_tone, dict):
            raise ValueError("Agent release tone must be an object")
        agent_tone = raw_tone.get("style")
        if agent_tone is not None and not isinstance(agent_tone, str):
            raise ValueError("Agent release tone.style must be a string")
        raw_price_versions = release_snapshot.get("model_price_versions", {})
        if not isinstance(raw_price_versions, dict) or any(
            not isinstance(model_id, str)
            or not isinstance(version, int)
            or isinstance(version, bool)
            or version <= 0
            for model_id, version in raw_price_versions.items()
        ):
            raise ValueError("Agent release model_price_versions must map model IDs to versions")
        model_price_versions: Mapping[str, int] = raw_price_versions
        legacy_unpinned_prices = "model_price_versions" not in release_snapshot

        self._scenarios = tuple(
            (
                scenario,
                _compile_scenario(
                    scenario,
                    embedding_provider=embedding_provider,
                    llm_node_executor=llm_node_executor,
                    skills=skills,
                    agent_prompt=agent_prompt,
                    agent_tone=agent_tone,
                    session_factory=session_factory,
                    model_price_versions=model_price_versions,
                    legacy_unpinned_prices=legacy_unpinned_prices,
                ),
            )
            for scenario in sorted(
                (item for item in graph.scenarios if item.enabled),
                key=lambda item: (-item.priority, item.id),
            )
        )
        self._llm_node_executor = llm_node_executor
        self._embedding_provider = embedding_provider
        self._session_factory = session_factory
        self._model_price_versions = model_price_versions
        self._legacy_unpinned_prices = legacy_unpinned_prices
        self._skills = skills
        self._agent_prompt = agent_prompt
        self._agent_tone = agent_tone
        self._rag_settings = release_snapshot.get("rag")
        self._business_variable_keys = {
            field.key
            for scenario in graph.scenarios
            for node in scenario.nodes
            if isinstance(node, LlmNode)
            for field in node.extraction_schema
        }

    @retrieval_response
    async def respond(self, message: InboundMessage) -> DialogRuntimeResult:
        if (message.active_scenario_id is None) != (message.active_node_id is None):
            return DialogRuntimeResult(handoff_reason="invalid_llm_cursor")
        if message.active_scenario_id is not None:
            resumed = self._resumable_scenario(
                message.active_scenario_id,
                message.active_node_id,
            )
            if resumed is None:
                return DialogRuntimeResult(handoff_reason="invalid_llm_cursor")
            return await self._respond_with(
                resumed,
                message,
            )

        for scenario, compiled_graph in self._scenarios:
            result = await self._respond_with(
                (scenario, compiled_graph),
                message,
            )
            if result.outbound_texts or result.handoff_reason != "unmatched_scenario":
                return result
        return DialogRuntimeResult(handoff_reason="unmatched_scenario")

    async def _respond_with(
        self,
        compiled_scenario: tuple[Scenario, object],
        message: InboundMessage,
    ) -> DialogRuntimeResult:
        scenario, compiled_graph = compiled_scenario
        try:
            result = await compiled_graph.ainvoke(
                {
                    "event_text": message.text,
                    "outbound_texts": [],
                    "history": tuple(project_ai_history(message.history)),
                    "variables": project_ai_variables(
                        message.variables, allowed_keys=self._business_variable_keys
                    ),
                    "variable_updates": (),
                    "llm_usages": (),
                    "active_scenario_id": "",
                    "active_node_id": "",
                    "project_currency": message.project_currency,
                    "dialog_settings": message.dialog_settings,
                    "project_id": message.project_id,
                    "session_id": message.session_id,
                    "correlation_id": message.correlation_id,
                    "customer_collection_ready": message.customer_collection_ready,
                    "customer_collection_skipped": message.customer_collection_skipped,
                },
                config={"recursion_limit": 66},
            )
        except LLMNodeExecutionError as exc:
            if exc.code in {"unknown_outcome", "invalid_llm_output"}:
                logging.getLogger(__name__).warning(
                    "LLM node output rejected; returning clarification prompt",
                    extra={
                        "scenario_id": scenario.id,
                        "correlation_id": message.correlation_id,
                        "error_code": exc.code,
                    },
                )
                return DialogRuntimeResult(
                    outbound_texts=(
                        "Не смог обработать ваш запрос. Попробуйте задать его по-другому.",
                    ),
                    stage_complete=False,
                    active_scenario_id=exc.scenario_id or scenario.id,
                    active_node_id=exc.node_id,
                    llm_usage=exc.usage,
                )
            logging.getLogger(__name__).warning(
                "LLM node response rejected; handing off to operator",
                extra={
                    "scenario_id": scenario.id,
                    "correlation_id": message.correlation_id,
                    "error_reason": str(exc),
                    "handoff_reason": f"invalid_llm_result:{scenario.id}",
                },
            )
            return DialogRuntimeResult(
                handoff_reason=f"invalid_llm_result:{scenario.id}",
                llm_usage=exc.usage,
            )
        outbound_texts = tuple(result.get("outbound_texts", []))
        llm_usage = aggregate_llm_usage(result.get("llm_usages", ()))
        if not outbound_texts:
            return DialogRuntimeResult(
                handoff_reason="unmatched_scenario",
                llm_usage=llm_usage,
            )
        stage_complete = result.get("stage_complete")
        active_scenario_id = result.get("active_scenario_id") or None
        active_node_id = result.get("active_node_id") or None
        if stage_complete is False:
            return DialogRuntimeResult(
                outbound_texts=outbound_texts,
                stage_complete=False,
                active_scenario_id=active_scenario_id,
                active_node_id=active_node_id,
                variable_updates=result.get("variable_updates", ()),
                llm_usage=llm_usage,
            )
        return DialogRuntimeResult(
            outbound_texts=outbound_texts,
            stage_complete=stage_complete,
            variable_updates=result.get("variable_updates", ()),
            llm_usage=llm_usage,
        )

    def _resumable_scenario(
        self,
        scenario_id: str,
        node_id: str | None,
    ) -> tuple[Scenario, object] | None:
        for scenario, _ in self._scenarios:
            if scenario.id != scenario_id:
                continue
            if node_id is None or all(node.id != node_id for node in scenario.nodes):
                return None
            node = next(node for node in scenario.nodes if node.id == node_id)
            if not isinstance(node, LlmNode):
                return None
            return (
                scenario,
                _compile_scenario(
                    scenario,
                    entry_node_id=node_id,
                    llm_node_executor=self._llm_node_executor,
                    embedding_provider=self._embedding_provider,
                    skills=self._skills,
                    agent_prompt=self._agent_prompt,
                    agent_tone=self._agent_tone,
                    session_factory=self._session_factory,
                    model_price_versions=self._model_price_versions,
                    legacy_unpinned_prices=self._legacy_unpinned_prices,
                ),
            )
        return None


def _compile_scenario(
    scenario: Scenario,
    *,
    entry_node_id: str | None = None,
    llm_node_executor: LLMNodeExecutor | None = None,
    embedding_provider: EmbeddingProvider | None = None,
    skills: tuple[SkillDefinition, ...] = (),
    agent_prompt: str | None = None,
    agent_tone: str | None = None,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    model_price_versions: Mapping[str, int] | None = None,
    legacy_unpinned_prices: bool = False,
):
    node_names = {node.id: f"node_{index}" for index, node in enumerate(scenario.nodes)}
    graph = StateGraph(_ScenarioState)
    for node in scenario.nodes:
        graph.add_node(
            node_names[node.id],
            _build_node(
                node,
                scenario_id=scenario.id,
                llm_node_executor=llm_node_executor,
                embedding_provider=embedding_provider,
                skills=skills,
                agent_prompt=agent_prompt,
                agent_tone=agent_tone,
                session_factory=session_factory,
                model_price_versions=model_price_versions or {},
                legacy_unpinned_prices=legacy_unpinned_prices,
            ),
        )
    graph.add_edge(START, node_names[entry_node_id or scenario.entry_node_id])

    outgoing: dict[str, list[ScenarioEdge]] = {node.id: [] for node in scenario.nodes}
    for edge in scenario.edges:
        outgoing[edge.source].append(edge)

    for node in scenario.nodes:
        if isinstance(node, EndNode):
            graph.add_edge(node_names[node.id], END)
        elif isinstance(node, ConditionNode):
            branches = {edge.branch: node_names[edge.target] for edge in outgoing[node.id]}
            graph.add_conditional_edges(
                node_names[node.id],
                _route_condition,
                branches,
            )
        elif isinstance(node, LlmNode):
            branches = {edge.branch: node_names[edge.target] for edge in outgoing[node.id]}
            branches["__resume__"] = END
            graph.add_conditional_edges(
                node_names[node.id],
                _route_llm,
                branches,
            )
        else:
            graph.add_edge(
                node_names[node.id],
                node_names[outgoing[node.id][0].target],
            )
    return graph.compile()


def _build_node(
    node: ScenarioNode,
    *,
    scenario_id: str,
    llm_node_executor: LLMNodeExecutor | None,
    embedding_provider: EmbeddingProvider | None,
    skills: tuple[SkillDefinition, ...],
    agent_prompt: str | None,
    agent_tone: str | None,
    session_factory: async_sessionmaker[AsyncSession] | None,
    model_price_versions: Mapping[str, int],
    legacy_unpinned_prices: bool,
):
    async def execute(state: _ScenarioState) -> dict[str, object]:
        if isinstance(node, ConditionNode):
            return {
                "condition_matched": await _matches_conditions(
                    state.get("event_text", ""),
                    node,
                    embedding_provider,
                    session_factory=session_factory,
                    model_price_versions=model_price_versions,
                    project_id=state.get("project_id", ""),
                    scenario_id=scenario_id,
                    correlation_id=state.get("correlation_id", ""),
                    legacy_unpinned_prices=legacy_unpinned_prices,
                )
            }
        if isinstance(node, ActionNode):
            selected_text = random.choice(node.text_variants)
            return {
                "outbound_texts": [
                    *state.get("outbound_texts", []),
                    selected_text,
                ]
            }
        if isinstance(node, LlmNode):
            if llm_node_executor is None:
                raise LLMNodeExecutionError(f"LLM node {node.id!r} has no configured executor")
            try:
                execution = await llm_node_executor.execute(
                    node=node,
                    scenario_id=scenario_id,
                    message=state.get("event_text", ""),
                    history=state.get("history", ()),
                    variables=state.get("variables", {}),
                    project_currency=state.get("project_currency"),
                    project_id=state.get("project_id", ""),
                    session_id=state.get("session_id", ""),
                    correlation_id=state.get("correlation_id", ""),
                    skills=skills,
                    agent_prompt=(
                        (agent_prompt or "") + CUSTOMER_COLLECTION_COMPLETED_INSTRUCTIONS
                        if state.get("customer_collection_ready") is True
                        else (agent_prompt or "") + CUSTOMER_COLLECTION_SKIPPED_INSTRUCTIONS
                        if state.get("customer_collection_skipped") is True
                        else agent_prompt
                    ),
                    agent_tone=agent_tone,
                    history_token_limit=_history_token_limit(state.get("dialog_settings", {})),
                )
            except LLMNodeExecutionError as exc:
                failed_usages = state.get("llm_usages", ())
                if exc.usage is not None:
                    failed_usages = (*failed_usages, exc.usage)
                raise LLMNodeExecutionError(
                    str(exc),
                    usage=aggregate_llm_usage(failed_usages),
                    code=exc.code,
                    scenario_id=exc.scenario_id or scenario_id,
                    node_id=exc.node_id or node.id,
                ) from exc
            llm_usages = state.get("llm_usages", ())
            if execution.usage is not None:
                llm_usages = (*llm_usages, execution.usage)
            if execution.stage_complete:
                declared_outcomes = {outcome.id for outcome in node.outcomes}
                if execution.outcome not in declared_outcomes:
                    raise LLMNodeExecutionError(
                        "LLM node selected an unknown outcome",
                        usage=aggregate_llm_usage(llm_usages),
                        code="unknown_outcome",
                        scenario_id=scenario_id,
                        node_id=node.id,
                    )
            elif execution.outcome is not None:
                raise LLMNodeExecutionError(
                    "Incomplete LLM node must not select an outcome",
                    usage=aggregate_llm_usage(llm_usages),
                    code="invalid_llm_output",
                    scenario_id=scenario_id,
                    node_id=node.id,
                )
            try:
                updates = to_variable_updates(
                    execution,
                    node=node,
                    scenario_id=scenario_id,
                )
            except LLMNodeExecutionError as exc:
                raise LLMNodeExecutionError(
                    str(exc),
                    usage=aggregate_llm_usage(llm_usages),
                    code=exc.code or "invalid_llm_output",
                    scenario_id=scenario_id,
                    node_id=node.id,
                ) from exc
            all_updates = (*state.get("variable_updates", ()), *updates)
            variables = dict(state.get("variables", {}))
            variables.update({update.key: update.value for update in updates})
            return {
                "outbound_texts": [
                    *state.get("outbound_texts", []),
                    execution.response_text,
                ],
                "llm_outcome": execution.outcome or "__resume__",
                "stage_complete": execution.stage_complete,
                "active_scenario_id": ("" if execution.stage_complete else scenario_id),
                "active_node_id": ("" if execution.stage_complete else node.id),
                "variable_updates": all_updates,
                "llm_usages": llm_usages,
                "variables": variables,
            }
        return {}

    return execute


def _route_condition(state: _ScenarioState) -> str:
    return "true" if state.get("condition_matched", False) else "false"


def _route_llm(state: _ScenarioState) -> str:
    return state.get("llm_outcome", "__resume__")


async def _matches_conditions(
    text: str,
    node: ConditionNode,
    embedding_provider: EmbeddingProvider | None,
    *,
    session_factory: async_sessionmaker[AsyncSession] | None = None,
    model_price_versions: Mapping[str, int],
    project_id: str,
    scenario_id: str,
    correlation_id: str,
    legacy_unpinned_prices: bool,
) -> bool:
    normalized_text = text.casefold()
    matches: list[bool] = []
    for condition_index, condition in enumerate(node.conditions):
        if condition.match_type == "semantic":
            if embedding_provider is None:
                raise RuntimeError("Semantic scenario matching requires an embedding provider")
            texts = [text, *condition.value]
            if session_factory is None:
                embedding = await embedding_provider.embed(texts=texts)
            else:
                if not project_id or not correlation_id:
                    raise LLMNodeExecutionError(
                        "Billed semantic matching requires project and correlation context"
                    )
                operation_id = hashlib.sha256(
                    json.dumps(
                        [
                            correlation_id,
                            project_id,
                            scenario_id,
                            node.id,
                            condition_index,
                        ],
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ).encode("utf-8")
                ).hexdigest()
                billed = await run_billed_embedding_call(
                    session_factory,
                    provider=embedding_provider,
                    account_id=None,
                    project_id=project_id,
                    operation_id=operation_id,
                    model_id=embedding_provider.model_id,
                    price_version=None,
                    texts=texts,
                )
                embedding = billed.response
            scores = _semantic_scores(embedding.vectors)
            matches.append(max(scores, default=0.0) >= condition.threshold)
        else:
            matches.append(_text_matches(normalized_text, condition.match_type, condition.value))
    return all(matches) if node.match_mode == "all" else any(matches)


def _text_matches(text: str, match_type: str, values: list[str]) -> bool:
    normalized_values = [value.casefold() for value in values]
    if match_type == "exact":
        return text in normalized_values
    return any(value in text for value in normalized_values)


def _semantic_scores(
    vectors: tuple[tuple[float, ...], ...],
) -> tuple[float, ...]:
    if len(vectors) < 2:
        raise RuntimeError("Embedding provider returned too few vectors")
    query = vectors[0]
    if not query:
        raise RuntimeError("Embedding provider returned an empty vector")
    query_norm = _vector_norm(query)
    if query_norm == 0:
        raise RuntimeError("Embedding provider returned a zero query vector")

    scores: list[float] = []
    for candidate in vectors[1:]:
        if len(candidate) != len(query):
            raise RuntimeError("Embedding provider returned inconsistent dimensions")
        candidate_norm = _vector_norm(candidate)
        if candidate_norm == 0:
            raise RuntimeError("Embedding provider returned a zero candidate vector")
        cosine = sum(
            query_value * candidate_value
            for query_value, candidate_value in zip(query, candidate, strict=True)
        ) / (query_norm * candidate_norm)
        scores.append(max(0.0, cosine) * 100)
    return tuple(scores)


def _vector_norm(vector: tuple[float, ...]) -> float:
    if not all(isfinite(value) for value in vector):
        raise RuntimeError("Embedding provider returned a non-finite vector")
    return sqrt(sum(value * value for value in vector))
