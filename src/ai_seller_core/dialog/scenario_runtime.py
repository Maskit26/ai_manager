from __future__ import annotations

import random
from typing import TypedDict

from langgraph.graph import END, START, StateGraph

from ai_seller_core.dialog.runtime import DialogRuntimeResult, InboundMessage
from ai_seller_core.scenarios.config import (
    ActionNode,
    ConditionNode,
    EndNode,
    ResponseSettings,
    Scenario,
    ScenarioEdge,
    ScenarioNode,
    validate_scenario_graph,
)


class _ScenarioState(TypedDict, total=False):
    event_text: str
    outbound_texts: list[str]
    condition_matched: bool


class ScenarioRuntime:
    def __init__(self, release_snapshot: dict[str, object]) -> None:
        scenario_graph = release_snapshot.get("scenario_graph")
        graph = validate_scenario_graph(scenario_graph)
        response_settings = release_snapshot.get("response_settings")
        settings = ResponseSettings.model_validate(response_settings)
        if settings.unmatched_action != "handoff_to_operator":
            raise ValueError("Unsupported scenario unmatched_action")

        self._scenarios = tuple(
            (
                scenario,
                _compile_scenario(scenario),
            )
            for scenario in sorted(
                (item for item in graph.scenarios if item.enabled),
                key=lambda item: (-item.priority, item.id),
            )
        )

    async def respond(self, message: InboundMessage) -> DialogRuntimeResult:
        for _, compiled_graph in self._scenarios:
            result = await compiled_graph.ainvoke(
                {"event_text": message.text, "outbound_texts": []},
                config={"recursion_limit": 66},
            )
            outbound_texts = tuple(result.get("outbound_texts", []))
            if outbound_texts:
                return DialogRuntimeResult(outbound_texts=outbound_texts)
        return DialogRuntimeResult(handoff_reason="unmatched_scenario")


def _compile_scenario(scenario: Scenario):
    node_names = {
        node.id: f"node_{index}"
        for index, node in enumerate(scenario.nodes)
    }
    graph = StateGraph(_ScenarioState)
    for node in scenario.nodes:
        graph.add_node(node_names[node.id], _build_node(node))
    graph.add_edge(START, node_names[scenario.entry_node_id])

    outgoing: dict[str, list[ScenarioEdge]] = {
        node.id: [] for node in scenario.nodes
    }
    for edge in scenario.edges:
        outgoing[edge.source].append(edge)

    for node in scenario.nodes:
        if isinstance(node, EndNode):
            graph.add_edge(node_names[node.id], END)
        elif isinstance(node, ConditionNode):
            branches = {
                edge.branch: node_names[edge.target]
                for edge in outgoing[node.id]
            }
            graph.add_conditional_edges(
                node_names[node.id],
                _route_condition,
                branches,
            )
        else:
            graph.add_edge(
                node_names[node.id],
                node_names[outgoing[node.id][0].target],
            )
    return graph.compile()


def _build_node(node: ScenarioNode):
    async def execute(state: _ScenarioState) -> dict[str, object]:
        if isinstance(node, ConditionNode):
            return {
                "condition_matched": _matches_conditions(
                    state.get("event_text", ""),
                    node,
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
        return {}

    return execute


def _route_condition(state: _ScenarioState) -> str:
    return "true" if state.get("condition_matched", False) else "false"


def _matches_conditions(text: str, node: ConditionNode) -> bool:
    normalized_text = text.casefold()
    matches = [
        _text_matches(normalized_text, condition.match_type, condition.value)
        for condition in node.conditions
    ]
    return all(matches) if node.match_mode == "all" else any(matches)


def _text_matches(text: str, match_type: str, values: list[str]) -> bool:
    normalized_values = [value.casefold() for value in values]
    if match_type == "exact":
        return text in normalized_values
    return any(value in text for value in normalized_values)
