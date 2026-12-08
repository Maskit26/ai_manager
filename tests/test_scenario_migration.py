from copy import deepcopy

import pytest

from ai_seller_core.scenarios.config import (
    ScenarioGraphValidationError,
    validate_scenario_graph,
)
from ai_seller_core.scenarios.migration import migrate_scenario_graph


def _graph(*, schema_version: int = 1) -> dict:
    return {
        "schema_version": schema_version,
        "groups": [{"id": "default", "name": "Default"}],
        "scenarios": [
            {
                "id": "scenario",
                "group_id": "default",
                "enabled": True,
                "priority": 10,
                "entry_node_id": "trigger",
                "nodes": [
                    {
                        "id": "trigger",
                        "type": "trigger",
                        "event": "message.received",
                    },
                    {
                        "id": "reply",
                        "type": "action",
                        "action": "send_message",
                        "text_variants": ["Hello"],
                    },
                    {"id": "end", "type": "end"},
                ],
                "edges": [
                    {"source": "trigger", "target": "reply"},
                    {"source": "reply", "target": "end"},
                ],
            }
        ],
    }


def _llm_graph() -> dict:
    graph = _graph(schema_version=2)
    scenario = graph["scenarios"][0]
    scenario["nodes"][1] = {
        "id": "reply",
        "type": "llm",
        "goal": "Help the customer choose a product",
        "completion_condition": "The product request is clear",
        "outcomes": [
            {"id": "complete", "description": "The request is complete"},
            {"id": "clarify", "description": "Clarification is required"},
        ],
        "allowed_tools": ["catalog.search"],
        "extraction_schema": [
            {
                "key": "budget",
                "type": "decimal",
                "description": "Customer budget",
                "required": False,
            }
        ],
    }
    scenario["nodes"].append({"id": "clarify_end", "type": "end"})
    scenario["edges"] = [
        {"source": "trigger", "target": "reply"},
        {"source": "reply", "target": "end", "branch": "complete"},
        {"source": "reply", "target": "clarify_end", "branch": "clarify"},
    ]
    return graph


def test_v1_to_v2_migration_is_deterministic_and_does_not_mutate_source() -> None:
    source = _graph()
    original = deepcopy(source)

    first, first_chain = migrate_scenario_graph(source)
    second, second_chain = migrate_scenario_graph(source)

    assert source == original
    assert first == second
    assert first_chain == second_chain == ("v1->v2",)
    assert first["schema_version"] == 2
    validate_scenario_graph(first)


def test_migrating_current_graph_is_an_idempotent_copy() -> None:
    source = _graph(schema_version=2)

    migrated, chain = migrate_scenario_graph(source)
    remigrated, next_chain = migrate_scenario_graph(migrated)

    assert migrated == validate_scenario_graph(source).model_dump(mode="json")
    assert remigrated == migrated
    assert migrated is not source
    assert chain == ()
    assert next_chain == ()


def test_llm_node_is_valid_only_in_schema_v2() -> None:
    validate_scenario_graph(_llm_graph())

    graph_v1 = _llm_graph()
    graph_v1["schema_version"] = 1
    with pytest.raises(ScenarioGraphValidationError, match="schema version 2"):
        validate_scenario_graph(graph_v1)


def test_llm_node_requires_exactly_one_edge_for_each_outcome() -> None:
    graph = _llm_graph()
    graph["scenarios"][0]["edges"].append(
        {"source": "reply", "target": "end", "branch": "complete"}
    )

    with pytest.raises(ScenarioGraphValidationError, match="one edge per outcome"):
        validate_scenario_graph(graph)


def test_llm_node_rejects_duplicate_outcomes() -> None:
    graph = _llm_graph()
    graph["scenarios"][0]["nodes"][1]["outcomes"][1]["id"] = "complete"

    with pytest.raises(ScenarioGraphValidationError, match="duplicate outcome IDs"):
        validate_scenario_graph(graph)


def test_llm_node_rejects_unknown_extraction_type() -> None:
    graph = _llm_graph()
    graph["scenarios"][0]["nodes"][1]["extraction_schema"][0]["type"] = "float"

    with pytest.raises(ScenarioGraphValidationError, match="extraction_schema"):
        validate_scenario_graph(graph)


def test_llm_node_rejects_duplicate_extraction_keys() -> None:
    graph = _llm_graph()
    field = graph["scenarios"][0]["nodes"][1]["extraction_schema"][0]
    graph["scenarios"][0]["nodes"][1]["extraction_schema"].append(deepcopy(field))

    with pytest.raises(ScenarioGraphValidationError, match="duplicate extraction keys"):
        validate_scenario_graph(graph)
