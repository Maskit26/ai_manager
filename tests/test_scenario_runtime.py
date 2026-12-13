from types import SimpleNamespace

import pytest
from sqlalchemy.ext.asyncio import async_sessionmaker

from ai_seller_core.dialog.embedding_provider import EmbeddingResult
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


def _scenario_graph(
    *scenarios: dict[str, object],
    groups: list[dict[str, str]] | None = None,
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "groups": groups if groups is not None else [{"id": "default", "name": "Default"}],
        "scenarios": list(scenarios),
    }


def _snapshot(
    *scenarios: dict[str, object],
    groups: list[dict[str, str]] | None = None,
) -> dict[str, object]:
    return {
        "response_settings": {"unmatched_action": "handoff_to_operator"},
        "scenario_graph": _scenario_graph(*scenarios, groups=groups),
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
                scenario_id="aaa-low-priority",
                priority=10,
                match_type="partial",
                values=["hello"],
                reply="partial match",
            ),
            _scenario(
                scenario_id="zzz-high-priority",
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


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("match_type", "values", "text", "matched"),
    [
        ("exact", ["HELLO"], "hELLo", True),
        ("exact", ["HELLO"], "please say hello", False),
        ("partial", ["hello"], "please say HELLO!", True),
    ],
)
async def test_runtime_exact_and_partial_text_matching(
    match_type: str,
    values: list[str],
    text: str,
    matched: bool,
) -> None:
    runtime = ScenarioRuntime(
        _snapshot(
            _scenario(
                scenario_id="match",
                priority=1,
                match_type=match_type,
                values=values,
                reply="matched",
            )
        )
    )

    result = await runtime.respond(_message(text))

    assert result.outbound_texts == (("matched",) if matched else ())
    assert result.handoff_reason == (None if matched else "unmatched_scenario")


class _EmbeddingProvider:
    def __init__(
        self,
        vectors: tuple[tuple[float, ...], ...],
    ) -> None:
        self.vectors = vectors
        self.texts: list[str] | None = None

    async def embed(self, *, texts: list[str]) -> EmbeddingResult:
        self.texts = texts
        return EmbeddingResult(vectors=self.vectors, input_tokens=len(texts))


class _BilledEmbeddingProvider(_EmbeddingProvider):
    model_id = "embedding-model"


@pytest.mark.anyio
async def test_runtime_semantically_matches_conditions_values() -> None:
    scenario = _scenario(
        scenario_id="semantic",
        priority=1,
        match_type="semantic",
        values=["price question", "product cost"],
        reply="matched",
    )
    provider = _EmbeddingProvider(vectors=((1.0, 0.0), (0.8, 0.6), (-1.0, 0.0)))

    result = await ScenarioRuntime(
        _snapshot(scenario),
        embedding_provider=provider,
    ).respond(_message("how much is this"))

    assert result.outbound_texts == ("matched",)
    assert provider.texts == ["how much is this", "price question", "product cost"]


@pytest.mark.anyio
async def test_runtime_semantic_matching_ignores_release_embedding_price_pin(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scenario = _scenario(
        scenario_id="semantic",
        priority=1,
        match_type="semantic",
        values=["price question"],
        reply="matched",
    )
    provider = _BilledEmbeddingProvider(vectors=((1.0, 0.0), (0.8, 0.6)))
    captured_price_versions: list[int | None] = []
    captured_model_ids: list[str] = []

    async def fake_run_billed_embedding_call(
        session_factory: object,
        *,
        provider: _BilledEmbeddingProvider,
        model_id: str,
        price_version: int | None,
        texts: list[str],
        **kwargs: object,
    ) -> SimpleNamespace:
        del session_factory, kwargs
        captured_model_ids.append(model_id)
        captured_price_versions.append(price_version)
        return SimpleNamespace(response=await provider.embed(texts=texts))

    monkeypatch.setattr(
        "ai_seller_core.dialog.scenario_runtime.run_billed_embedding_call",
        fake_run_billed_embedding_call,
    )
    snapshot = _snapshot(scenario)
    snapshot["model_price_versions"] = {"embedding-model": 7}

    result = await ScenarioRuntime(
        snapshot,
        embedding_provider=provider,
        session_factory=async_sessionmaker(),
    ).respond(_message("how much is this"))

    assert result.outbound_texts == ("matched",)
    assert captured_model_ids == ["embedding-model"]
    assert captured_price_versions == [None]


@pytest.mark.anyio
async def test_runtime_semantic_matching_uses_configured_threshold() -> None:
    scenario = _scenario(
        scenario_id="semantic-threshold",
        priority=1,
        match_type="semantic",
        values=["product cost"],
        reply="matched",
    )
    scenario["nodes"][1]["conditions"][0]["threshold"] = 81
    provider = _EmbeddingProvider(vectors=((1.0, 0.0), (0.8, 0.6)))

    result = await ScenarioRuntime(
        _snapshot(scenario),
        embedding_provider=provider,
    ).respond(_message("how much is this"))

    assert result.outbound_texts == ()
    assert result.handoff_reason == "unmatched_scenario"


@pytest.mark.anyio
async def test_runtime_semantic_matching_requires_provider() -> None:
    runtime = ScenarioRuntime(
        _snapshot(
            _scenario(
                scenario_id="semantic",
                priority=1,
                match_type="semantic",
                values=["price question"],
                reply="matched",
            )
        )
    )

    with pytest.raises(RuntimeError, match="requires an embedding provider"):
        await runtime.respond(_message("how much is this"))


@pytest.mark.anyio
@pytest.mark.parametrize(
    ("match_mode", "text", "matched"),
    [
        ("all", "hello price", True),
        ("all", "hello only", False),
        ("any", "price only", True),
        ("any", "neither phrase", False),
    ],
)
async def test_runtime_combines_conditions_with_and_or(
    match_mode: str,
    text: str,
    matched: bool,
) -> None:
    scenario = _scenario(
        scenario_id="conditions",
        priority=1,
        match_type="partial",
        values=["unused"],
        reply="matched",
    )
    condition_node = scenario["nodes"][1]
    condition_node["match_mode"] = match_mode
    condition_node["conditions"] = [
        {
            "field": "event.text",
            "operator": "text_match",
            "match_type": "partial",
            "value": ["hello"],
        },
        {
            "field": "event.text",
            "operator": "text_match",
            "match_type": "partial",
            "value": ["price"],
        },
    ]

    result = await ScenarioRuntime(_snapshot(scenario)).respond(_message(text))

    assert result.outbound_texts == (("matched",) if matched else ())
    assert result.handoff_reason == (None if matched else "unmatched_scenario")


@pytest.mark.anyio
async def test_runtime_false_branch_ends_scenario_and_tries_next() -> None:
    runtime = ScenarioRuntime(
        _snapshot(
            _scenario(
                scenario_id="first",
                priority=10,
                match_type="exact",
                values=["other"],
                reply="wrong",
            ),
            _scenario(
                scenario_id="second",
                priority=5,
                match_type="exact",
                values=["hello"],
                reply="second scenario",
            ),
        )
    )

    result = await runtime.respond(_message("hello"))

    assert result.outbound_texts == ("second scenario",)
    assert result.handoff_reason is None


@pytest.mark.anyio
async def test_runtime_breaks_priority_ties_by_id_not_group() -> None:
    group_a_scenario = _scenario(
        scenario_id="z-scenario",
        priority=5,
        match_type="exact",
        values=["hello"],
        reply="group would win",
    )
    group_a_scenario["group_id"] = "group-a"
    group_z_scenario = _scenario(
        scenario_id="a-scenario",
        priority=5,
        match_type="exact",
        values=["hello"],
        reply="id wins",
    )
    group_z_scenario["group_id"] = "group-z"
    runtime = ScenarioRuntime(
        _snapshot(
            group_a_scenario,
            group_z_scenario,
            groups=[
                {"id": "group-a", "name": "A"},
                {"id": "group-z", "name": "Z"},
            ],
        )
    )

    result = await runtime.respond(_message("hello"))

    assert result.outbound_texts == ("id wins",)
    assert result.handoff_reason is None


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
    assert raised.value.details[0].field == ("scenario_graph.scenarios[0].nodes[1].id")


@pytest.mark.parametrize(
    ("invalid_connection", "expected_field"),
    [
        ("unknown_target", "scenario_graph.scenarios[0].edges[0].target"),
        ("condition_missing_branch", "scenario_graph.scenarios[0].edges[1].branch"),
        ("branch_on_action", "scenario_graph.scenarios[0].edges[3].branch"),
        ("end_has_outgoing", "scenario_graph.scenarios[0].nodes[3].id"),
    ],
)
def test_scenario_graph_rejects_invalid_connections(
    invalid_connection: str,
    expected_field: str,
) -> None:
    scenario = _scenario(
        scenario_id="invalid-connection",
        priority=1,
        match_type="partial",
        values=["x"],
        reply="reply",
    )
    if invalid_connection == "unknown_target":
        scenario["edges"][0]["target"] = "missing"
    elif invalid_connection == "condition_missing_branch":
        del scenario["edges"][1]["branch"]
    elif invalid_connection == "branch_on_action":
        scenario["edges"][3]["branch"] = "true"
    else:
        scenario["edges"].append({"source": "end", "target": "reply"})

    with pytest.raises(ScenarioGraphValidationError) as raised:
        validate_scenario_graph(_scenario_graph(scenario))

    assert raised.value.details[0].field == expected_field


def test_scenario_graph_rejects_unknown_fields() -> None:
    graph = _scenario_graph(
        _scenario(
            scenario_id="unknown-field",
            priority=1,
            match_type="exact",
            values=["x"],
            reply="reply",
        )
    )
    graph["unexpected"] = True

    with pytest.raises(ScenarioGraphValidationError) as raised:
        validate_scenario_graph(graph)

    assert any(issue.field == "scenario_graph.unexpected" for issue in raised.value.details)


def test_scenario_graph_rejects_unknown_node_types() -> None:
    scenario = _scenario(
        scenario_id="unknown-node",
        priority=1,
        match_type="exact",
        values=["x"],
        reply="reply",
    )
    scenario["nodes"][2]["type"] = "unknown"

    with pytest.raises(ScenarioGraphValidationError) as raised:
        validate_scenario_graph(_scenario_graph(scenario))

    assert any("nodes[2]" in issue.field for issue in raised.value.details)


@pytest.mark.parametrize(
    "text_variants",
    [
        [],
        [" "],
        ["one", "two", "three", "four", "five", "six"],
    ],
)
def test_scenario_graph_rejects_invalid_text_variants(
    text_variants: list[str],
) -> None:
    scenario = _scenario(
        scenario_id="invalid-variants",
        priority=1,
        match_type="exact",
        values=["x"],
        reply="reply",
    )
    scenario["nodes"][2]["text_variants"] = text_variants

    with pytest.raises(ScenarioGraphValidationError) as raised:
        validate_scenario_graph(_scenario_graph(scenario))

    assert any(issue.field.endswith(".text_variants") for issue in raised.value.details)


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
