import pytest

from ai_seller_core.dialog.runtime import InboundMessage
from ai_seller_core.dialog.scenario_runtime import ScenarioRuntime
from ai_seller_core.persistence.agent_releases import (
    AgentConfigValidationError,
    _validate_config,
)
from ai_seller_core.scenarios.config import (
    ScenarioGraphValidationError,
    validate_scenario_graph,
)


def _scenario(
    *,
    scenario_id: str,
    priority: int,
    match_type: str,
    values: list[str],
    reply: str,
) -> dict[str, object]:
    return {
        "id": scenario_id,
        "group_id": "default",
        "enabled": True,
        "priority": priority,
        "entry_node_id": "trigger",
        "nodes": [
            {"id": "trigger", "type": "trigger", "event": "message.received"},
            {
                "id": "condition",
                "type": "condition",
                "match_mode": "any",
                "conditions": [
                    {
                        "field": "event.text",
                        "operator": "text_match",
                        "match_type": match_type,
                        "value": values,
                    }
                ],
            },
            {
                "id": "reply",
                "type": "action",
                "action": "send_message",
                "text_variants": [reply],
            },
            {"id": "end", "type": "end"},
        ],
        "edges": [
            {"source": "trigger", "target": "condition"},
            {"source": "condition", "target": "reply", "branch": "true"},
            {"source": "condition", "target": "end", "branch": "false"},
            {"source": "reply", "target": "end"},
        ],
    }


def _snapshot(*scenarios: dict[str, object]) -> dict[str, object]:
    return {
        "response_settings": {"unmatched_action": "handoff_to_operator"},
        "scenario_graph": {
            "schema_version": 1,
            "groups": [{"id": "default", "name": "Default"}],
            "scenarios": list(scenarios),
        },
    }


def _message(text: str) -> InboundMessage:
    return InboundMessage(
        project_id="project-1",
        session_id="session-1",
        text=text,
        correlation_id="correlation-1",
    )


def _published_config() -> dict[str, object]:
    return {
        "prompt": {},
        "tone": {},
        "model_settings": {},
        "sales_rules": {},
        "functions": {},
        **_snapshot(),
    }


@pytest.mark.anyio
async def test_runtime_uses_highest_priority_matching_scenario() -> None:
    runtime = ScenarioRuntime(
        _snapshot(
            _scenario(
                scenario_id="partial",
                priority=10,
                match_type="partial",
                values=["hello"],
                reply="partial match",
            ),
            _scenario(
                scenario_id="exact",
                priority=20,
                match_type="exact",
                values=["HELLO"],
                reply="exact match",
            ),
        )
    )

    result = await runtime.respond(_message("hello"))

    assert result.outbound_texts == ("exact match",)
    assert result.handoff_reason is None


@pytest.mark.anyio
async def test_runtime_hands_off_when_no_scenario_matches() -> None:
    runtime = ScenarioRuntime(
        _snapshot(
            _scenario(
                scenario_id="greeting",
                priority=1,
                match_type="exact",
                values=["hello"],
                reply="Hello!",
            )
        )
    )

    result = await runtime.respond(_message("need help"))

    assert result.outbound_texts == ()
    assert result.handoff_reason == "unmatched_scenario"


def test_scenario_graph_rejects_cycles() -> None:
    scenario = _scenario(
        scenario_id="loop",
        priority=1,
        match_type="partial",
        values=["x"],
        reply="reply",
    )
    scenario["edges"] = [
        {"source": "trigger", "target": "condition"},
        {"source": "condition", "target": "condition", "branch": "true"},
        {"source": "condition", "target": "end", "branch": "false"},
        {"source": "reply", "target": "end"},
    ]

    with pytest.raises(ScenarioGraphValidationError, match="cycles") as raised:
        validate_scenario_graph(
            {
                "schema_version": 1,
                "groups": [{"id": "default", "name": "Default"}],
                "scenarios": [scenario],
            }
        )
    assert raised.value.details[0].field == (
        "scenario_graph.scenarios[0].nodes[1].id"
    )


def test_scenario_graph_validation_errors_include_field_paths() -> None:
    scenario = _scenario(
        scenario_id="invalid",
        priority=1,
        match_type="partial",
        values=["x"],
        reply="reply",
    )
    scenario["nodes"][2]["text_variants"] = []

    with pytest.raises(ScenarioGraphValidationError) as raised:
        validate_scenario_graph(
            {
                "schema_version": 1,
                "groups": [{"id": "default", "name": "Default"}],
                "scenarios": [scenario],
            }
        )

    assert raised.value.details
    assert raised.value.details[0].field == (
        "scenario_graph.scenarios[0].nodes[2].action.text_variants"
    )


def test_agent_config_validation_prefixes_scenario_field_paths() -> None:
    scenario = _scenario(
        scenario_id="invalid",
        priority=1,
        match_type="partial",
        values=["x"],
        reply="reply",
    )
    scenario["nodes"][2]["text_variants"] = []

    with pytest.raises(AgentConfigValidationError) as raised:
        _validate_config(
            {
                "scenario_graph": {
                    "schema_version": 1,
                    "groups": [{"id": "default", "name": "Default"}],
                    "scenarios": [scenario],
                }
            }
        )

    assert raised.value.details[0].field == (
        "config.scenario_graph.scenarios[0].nodes[2].action.text_variants"
    )


def test_published_agent_config_requires_scenario_and_handoff_action() -> None:
    config = _published_config()
    _validate_config(config, published=True)

    config.pop("scenario_graph")
    with pytest.raises(AgentConfigValidationError, match="missing configuration"):
        _validate_config(config, published=True)

    config = _published_config()
    config["response_settings"] = {}
    with pytest.raises(AgentConfigValidationError, match="unmatched_action"):
        _validate_config(config, published=True)
