from ai_seller_core.scenarios.config import LlmNode, ScenarioGraph


def is_resumable_llm_cursor(
    graph: ScenarioGraph,
    *,
    scenario_id: str | None,
    node_id: str | None,
) -> bool:
    if scenario_id is None or node_id is None:
        return scenario_id is None and node_id is None

    return any(
        scenario.enabled
        and scenario.id == scenario_id
        and any(isinstance(node, LlmNode) and node.id == node_id for node in scenario.nodes)
        for scenario in graph.scenarios
    )
