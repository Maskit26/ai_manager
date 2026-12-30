from __future__ import annotations

import asyncio
import json

import pytest

from ai_seller_core.dialog.llm_node_executor import ProviderLLMNodeExecutor
from ai_seller_core.dialog.runtime import ModelTurn, ToolCall
from ai_seller_core.dialog.tool_executor import (
    RegisteredToolExecutor,
    StrictToolArguments,
    ToolArgumentError,
    ToolAuditRecord,
    ToolConfigurationError,
    ToolDefinition,
    ToolRegistry,
)
from ai_seller_core.scenarios.config import validate_scenario_graph


class _Arguments(StrictToolArguments):
    query: str
    limit: int = 5


class _AuditSink:
    def __init__(self) -> None:
        self.records: list[ToolAuditRecord] = []

    async def persist(self, record: ToolAuditRecord) -> None:
        self.records.append(record)


@pytest.mark.anyio
async def test_runtime_hides_unready_tools_and_executor_rechecks_readiness():
    ready = {"empty": False, "loaded": True}
    executions = []

    async def check(context):
        return ready[context.project_id]

    async def handler(context, arguments):
        executions.append(arguments)
        return {"products": []}

    registry = ToolRegistry()
    registry.register(
        ToolDefinition(
            name="catalog.search",
            description="Search",
            arguments_model=_Arguments,
            handler=handler,
            readiness=check,
        )
    )
    audit = _AuditSink()
    executor = RegisteredToolExecutor(registry, audit_sink=audit)
    assert (
        await executor.prepare_tools(
            project_id="empty",
            session_id="session",
            allowed_names=["catalog.search"],
        )
        == []
    )
    assert (
        len(
            await executor.prepare_tools(
                project_id="loaded",
                session_id="session",
                allowed_names=["catalog.search"],
            )
        )
        == 1
    )

    class Provider:
        calls = 0

        async def generate(self, *, messages, tools):
            self.calls += 1
            assert tools == []
            assert "No data tools are available" in messages[0]["content"]
            assert "Tools are not available in this runtime" not in messages[0]["content"]
            return ModelTurn(
                text=json.dumps(
                    {
                        "stage_complete": False,
                        "outcome": None,
                        "response_text": "What size and budget do you prefer?",
                        "extracted_values": {},
                    }
                )
            )

    provider = Provider()
    node = validate_scenario_graph(_llm_tool_graph()).scenarios[0].nodes[1]
    result = await ProviderLLMNodeExecutor(provider, tools=executor).execute(
        node=node,
        scenario_id="recommend",
        project_id="empty",
        session_id="session",
        message="Find a warm coat",
        history=(),
        variables={},
        project_currency="RUB",
    )
    assert result.response_text == "What size and budget do you prefer?"
    assert provider.calls == 1
    assert executions == []
    assert audit.records == []
    ready["loaded"] = False
    result = await executor.execute(
        project_id="loaded",
        session_id="session",
        allowed_names=["catalog.search"],
        call=ToolCall("catalog.search", {"query": "coat"}, "call-1"),
    )
    assert result == {"outcome": "unavailable", "error_code": "tool_not_ready"}
    assert executions == []
    assert audit.records[0].result == result


@pytest.mark.anyio
async def test_registered_tool_executor_validates_executes_and_audits() -> None:
    registry = ToolRegistry()
    contexts: list[tuple[str, str]] = []

    async def handler(context, arguments):
        contexts.append((context.project_id, context.session_id))
        return {"matches": [arguments["query"]]}

    registry.register(
        ToolDefinition(
            name="catalog.search",
            description="Search the project catalog",
            arguments_model=_Arguments,
            handler=handler,
        )
    )
    audit = _AuditSink()
    executor = RegisteredToolExecutor(registry, audit_sink=audit)

    result = await executor.execute(
        project_id="project-1",
        session_id="session-1",
        call=ToolCall(
            name="catalog.search",
            arguments={"query": "boots", "limit": 2},
            call_id="call-1",
        ),
        allowed_names=["catalog.search"],
    )

    assert result == {"matches": ["boots"]}
    assert contexts == [("project-1", "session-1")]
    assert audit.records[0].status == "completed"
    assert audit.records[0].arguments == {"query": "boots", "limit": 2}
    assert (
        executor.available_tools(
            project_id="project-1",
            allowed_names=["catalog.search"],
        )[0]["function"]["name"]
        == "catalog.search"
    )


@pytest.mark.anyio
async def test_registered_tool_executor_rejects_unknown_arguments() -> None:
    registry = ToolRegistry()

    async def handler(context, arguments):
        raise AssertionError("handler must not run")

    registry.register(
        ToolDefinition(
            name="catalog.search",
            description="Search the project catalog",
            arguments_model=_Arguments,
            handler=handler,
        )
    )
    audit = _AuditSink()
    executor = RegisteredToolExecutor(registry, audit_sink=audit)

    with pytest.raises(ToolArgumentError, match="Invalid arguments"):
        await executor.execute(
            project_id="project-1",
            session_id="session-1",
            call=ToolCall(
                name="catalog.search",
                arguments={"query": "boots", "project_id": "other"},
                call_id="call-1",
            ),
        )

    assert audit.records[0].status == "failed"
    assert audit.records[0].error_code == "ToolArgumentError"


@pytest.mark.anyio
async def test_registered_tool_executor_audits_timeout() -> None:
    registry = ToolRegistry()

    async def handler(context, arguments):
        await asyncio.sleep(0.05)
        return {}

    registry.register(
        ToolDefinition(
            name="slow",
            description="Slow tool",
            arguments_model=_Arguments,
            handler=handler,
            timeout_seconds=0.01,
        )
    )
    audit = _AuditSink()
    executor = RegisteredToolExecutor(registry, audit_sink=audit)

    with pytest.raises(TimeoutError):
        await executor.execute(
            project_id="project-1",
            session_id="session-1",
            call=ToolCall(
                name="slow",
                arguments={"query": "boots"},
                call_id="call-1",
            ),
        )

    assert audit.records[0].status == "failed"
    assert audit.records[0].error_code == "TimeoutError"


def test_tool_registry_rejects_unknown_scenario_allowlist() -> None:
    registry = ToolRegistry()

    with pytest.raises(ToolConfigurationError, match="unknown tool"):
        registry.available_tools(
            project_id="project-1",
            allowed_names=["missing.tool"],
        )


@pytest.mark.anyio
async def test_llm_node_executes_only_declared_allowed_tools() -> None:
    registry = ToolRegistry()

    async def handler(context, arguments):
        return {"query": arguments["query"], "matches": []}

    registry.register(
        ToolDefinition(
            name="catalog.search",
            description="Search the project catalog",
            arguments_model=_Arguments,
            handler=handler,
        )
    )
    audit = _AuditSink()
    executor = RegisteredToolExecutor(registry, audit_sink=audit)
    provider = _ToolProvider()
    graph = _llm_tool_graph()
    node = validate_scenario_graph(graph).scenarios[0].nodes[1]

    result = await ProviderLLMNodeExecutor(provider, tools=executor).execute(
        node=node,
        scenario_id="recommend",
        project_id="project-1",
        session_id="session-1",
        message="Find boots",
        history=(),
        variables={},
        project_currency="RUB",
    )

    assert result.stage_complete is True
    assert all(
        messages[0]["role"] == "system"
        and isinstance(messages[0]["content"], str)
        and "### PLATFORM CONSTITUTION AND SECURITY (TOP PRIORITY)" in messages[0]["content"]
        for messages in provider.messages
    )
    assert provider.tool_schemas[0]["function"]["name"] == "catalog.search"
    assert provider.messages[1][-1]["role"] == "tool"
    assert audit.records[0].tool_name == "catalog.search"


class _ToolProvider:
    def __init__(self) -> None:
        self.turns = iter(
            [
                ModelTurn(
                    text=None,
                    tool_calls=(
                        ToolCall(
                            name="catalog.search",
                            arguments={"query": "boots"},
                            call_id="call-1",
                        ),
                    ),
                ),
                ModelTurn(
                    text=json.dumps(
                        {
                            "stage_complete": True,
                            "outcome": "ready",
                            "response_text": "No matches were found.",
                            "extracted_values": {},
                        }
                    )
                ),
            ]
        )
        self.tool_schemas: list[dict[str, object]] = []
        self.messages: list[list[dict[str, object]]] = []

    async def generate(self, *, messages, tools):
        self.messages.append(messages)
        self.tool_schemas = tools
        return next(self.turns)


def _llm_tool_graph() -> dict[str, object]:
    return {
        "schema_version": 2,
        "groups": [{"id": "default", "name": "Default"}],
        "scenarios": [
            {
                "id": "recommend",
                "group_id": "default",
                "enabled": True,
                "priority": 1,
                "entry_node_id": "trigger",
                "nodes": [
                    {"id": "trigger", "type": "trigger", "event": "message.received"},
                    {
                        "id": "collect",
                        "type": "llm",
                        "goal": "Search for a product",
                        "completion_condition": "Search completed",
                        "outcomes": [{"id": "ready", "description": "Search completed"}],
                        "allowed_tools": ["catalog.search"],
                    },
                    {"id": "end", "type": "end"},
                ],
                "edges": [
                    {"source": "trigger", "target": "collect"},
                    {"source": "collect", "target": "end", "branch": "ready"},
                ],
            }
        ],
    }


@pytest.mark.parametrize(
    "arguments",
    [
        {"query": "boots", "customer_name": "PRIVATE_CONTACT_MARKER"},
        {"query": {"profile": {"unknown_extra": "PRIVATE_CONTACT_MARKER"}}},
        {"query": '{"customer_profile":{"unknown_extra":"PRIVATE_CONTACT_MARKER"}}'},
        {"query": "boots", "consent_status": "PRIVATE_CONTACT_MARKER"},
        {"query": "boots", "verification_status": "PRIVATE_CONTACT_MARKER"},
    ],
)
def test_tools_reject_contact_arguments_without_echoing_values(arguments):
    async def verify():
        calls = []

        async def handler(context, values):
            calls.append(values)
            return {"ok": True}

        registry = ToolRegistry()
        registry.register(
            ToolDefinition(
                name="catalog.search",
                description="Search",
                arguments_model=_Arguments,
                handler=handler,
            )
        )
        audit = _AuditSink()
        executor = RegisteredToolExecutor(registry=registry, audit_sink=audit)
        with pytest.raises(ToolArgumentError) as error:
            await executor.execute(
                project_id="project",
                session_id="session",
                call=ToolCall("catalog.search", arguments, "private-call"),
            )
        assert calls == []
        assert "PRIVATE_CONTACT_MARKER" not in str(error.value)
        assert "PRIVATE_CONTACT_MARKER" not in repr(audit.records)
        assert audit.records[0].status == "failed"

    asyncio.run(verify())


def test_tools_project_private_sources_before_audit_and_result():
    async def verify():
        profile = {
            "name": "НеРаспознатьИмяПоRegex",
            "phone": "+79123456789",
            "email": None,
            "private_extra": "PRIVATE_EXTRA_MARKER",
        }

        async def handler(context, values):
            return {
                "matches": ["business-result"],
                "profile": profile,
                "nested": {"data": {"source": "customer_collection", **profile}},
            }

        registry = ToolRegistry()
        registry.register(
            ToolDefinition(
                name="catalog.search",
                description="Search",
                arguments_model=_Arguments,
                handler=handler,
            )
        )
        audit = _AuditSink()
        executor = RegisteredToolExecutor(registry=registry, audit_sink=audit)
        result = await executor.execute(
            project_id="project",
            session_id="session",
            call=ToolCall("catalog.search", {"query": "boots"}, "business-call"),
        )
        assert result["matches"] == ["business-result"]
        combined = json.dumps(result, ensure_ascii=False) + repr(audit.records)
        assert profile["name"] not in combined and profile["private_extra"] not in combined
        assert profile["phone"] not in combined

    asyncio.run(verify())
