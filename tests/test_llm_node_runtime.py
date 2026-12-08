import json

import pytest

from ai_seller_core.dialog.llm_node_executor import (
    LLMNodeExecution,
    LLMNodeExecutionError,
    ProviderLLMNodeExecutor,
)
from ai_seller_core.dialog.runtime import InboundMessage, ModelTurn
from ai_seller_core.dialog.scenario_runtime import ScenarioRuntime


def _snapshot() -> dict:
    return {
        "response_settings": {"unmatched_action": "handoff_to_operator"},
        "scenario_graph": {
            "schema_version": 2,
            "groups": [{"id": "default", "name": "Default"}],
            "scenarios": [
                {
                    "id": "recommend",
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
                            "id": "collect",
                            "type": "llm",
                            "goal": "Collect the product type",
                            "completion_condition": "product_type is known",
                            "outcomes": [
                                {"id": "ready", "description": "Ready to continue"},
                                {"id": "not_found", "description": "No products exist"},
                            ],
                            "extraction_schema": [
                                {
                                    "key": "product_type",
                                    "type": "string",
                                    "description": "Requested product type",
                                    "required": True,
                                },
                                {
                                    "key": "budget",
                                    "type": "decimal",
                                    "description": "Optional budget",
                                    "required": False,
                                },
                            ],
                        },
                        {
                            "id": "reply",
                            "type": "action",
                            "action": "send_message",
                            "text_variants": ["Searching the catalog"],
                        },
                        {
                            "id": "not-found",
                            "type": "action",
                            "action": "send_message",
                            "text_variants": ["No product match"],
                        },
                        {"id": "end", "type": "end"},
                    ],
                    "edges": [
                        {"source": "trigger", "target": "collect"},
                        {"source": "collect", "target": "reply", "branch": "ready"},
                        {
                            "source": "collect",
                            "target": "not-found",
                            "branch": "not_found",
                        },
                        {"source": "reply", "target": "end"},
                        {"source": "not-found", "target": "end"},
                    ],
                }
            ],
        },
    }


class _Executor:
    def __init__(self, executions: list[LLMNodeExecution]) -> None:
        self.executions = iter(executions)
        self.scenario_ids: list[str] = []
        self.variables: list[dict[str, object]] = []

    async def execute(self, **kwargs):
        self.scenario_ids.append(kwargs["scenario_id"])
        self.variables.append(dict(kwargs["variables"]))
        return next(self.executions)


@pytest.mark.anyio
async def test_llm_node_routes_only_through_declared_outcome() -> None:
    executor = _Executor(
        [
            LLMNodeExecution(
                response_text="I will search now.",
                stage_complete=True,
                outcome="ready",
                extracted_values={"product_type": "boots", "budget": "1500.00"},
            )
        ]
    )
    runtime = ScenarioRuntime(_snapshot(), llm_node_executor=executor)

    result = await runtime.respond(
        InboundMessage(
            project_id="project",
            session_id="session",
            text="I need boots",
            correlation_id="correlation",
        )
    )

    assert result.outbound_texts == (
        "I will search now.",
        "Searching the catalog",
    )
    assert result.stage_complete is True
    assert result.active_scenario_id is None
    assert result.active_node_id is None
    assert [(item.key, item.value) for item in result.variable_updates] == [
        ("product_type", "boots"),
        ("budget", "1500.00"),
    ]


@pytest.mark.anyio
async def test_incomplete_llm_node_persists_cursor_and_resumes_same_node() -> None:
    executor = _Executor(
        [
            LLMNodeExecution(
                response_text="What product do you need?",
                stage_complete=False,
                outcome=None,
                extracted_values={},
            ),
            LLMNodeExecution(
                response_text="Thanks, I will search.",
                stage_complete=True,
                outcome="ready",
                extracted_values={"product_type": "coat"},
            ),
        ]
    )
    runtime = ScenarioRuntime(_snapshot(), llm_node_executor=executor)

    first = await runtime.respond(
        InboundMessage(
            project_id="project",
            session_id="session",
            text="Hello",
            correlation_id="correlation-1",
        )
    )
    assert first.outbound_texts == ("What product do you need?",)
    assert first.active_scenario_id == "recommend"
    assert first.active_node_id == "collect"
    assert executor.scenario_ids == ["recommend"]

    second = await runtime.respond(
        InboundMessage(
            project_id="project",
            session_id="session",
            text="A coat",
            correlation_id="correlation-2",
            active_scenario_id=first.active_scenario_id,
            active_node_id=first.active_node_id,
        )
    )
    assert second.outbound_texts == (
        "Thanks, I will search.",
        "Searching the catalog",
    )
    assert second.active_scenario_id is None
    assert executor.scenario_ids == ["recommend", "recommend"]


@pytest.mark.anyio
async def test_llm_result_rejects_unknown_outcome() -> None:
    provider = _Provider(
        json.dumps(
            {
                "stage_complete": True,
                "outcome": "invented",
                "response_text": "Done",
                "extracted_values": {"product_type": "boots"},
            }
        )
    )
    runtime = ScenarioRuntime(
        _snapshot(),
        llm_node_executor=ProviderLLMNodeExecutor(provider),
    )

    result = await runtime.respond(
        InboundMessage(
            project_id="project",
            session_id="session",
            text="Boots",
            correlation_id="correlation",
        )
    )

    assert result.handoff_reason == "invalid_llm_result:recommend"
    assert result.outbound_texts == ()


@pytest.mark.anyio
async def test_llm_result_rejects_unknown_extraction_key() -> None:
    provider = _Provider(
        json.dumps(
            {
                "stage_complete": True,
                "outcome": "ready",
                "response_text": "Done",
                "extracted_values": {
                    "product_type": "boots",
                    "secret": "must-not-persist",
                },
            }
        )
    )
    executor = ProviderLLMNodeExecutor(provider)

    with pytest.raises(LLMNodeExecutionError, match="Unknown extracted values"):
        await executor.execute(
            node=next(node for node in _snapshot_model().nodes if node.id == "collect"),
            scenario_id="recommend",
            message="Boots",
            history=(),
            variables={},
        )


@pytest.mark.anyio
async def test_llm_provider_result_accepts_canonical_decimal() -> None:
    provider = _Provider(
        json.dumps(
            {
                "stage_complete": True,
                "outcome": "ready",
                "response_text": "Searching",
                "extracted_values": {
                    "product_type": "boots",
                    "budget": "1500.00",
                },
            }
        )
    )
    executor = ProviderLLMNodeExecutor(provider)
    result = await executor.execute(
        node=next(node for node in _snapshot_model().nodes if node.id == "collect"),
        scenario_id="recommend",
        message="Boots",
        history=(),
        variables={},
    )

    assert result.extracted_values["budget"] == "1500.00"


@pytest.mark.anyio
async def test_llm_node_without_executor_hands_off_safely() -> None:
    runtime = ScenarioRuntime(_snapshot())

    result = await runtime.respond(
        InboundMessage(
            project_id="project",
            session_id="session",
            text="Boots",
            correlation_id="correlation",
        )
    )

    assert result.handoff_reason == "invalid_llm_result:recommend"
    assert result.outbound_texts == ()


class _Provider:
    def __init__(self, text: str) -> None:
        self.text = text

    async def generate(self, *, messages, tools):
        assert messages
        assert tools == []
        return ModelTurn(
            text=self.text,
            input_tokens=10,
            output_tokens=10,
        )


def _snapshot_model():
    from ai_seller_core.scenarios.config import validate_scenario_graph

    return validate_scenario_graph(_snapshot()["scenario_graph"]).scenarios[0]
