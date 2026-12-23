from __future__ import annotations

import asyncio
import json
from urllib.parse import parse_qs

import httpx
import pytest
from pydantic import SecretStr

from ai_seller_core.dialog.openai_compatible_provider import (
    ModelCatalogCache,
    OpenAICompatibleProvider,
)
from ai_seller_core.dialog.provider_errors import (
    LLMProviderAmbiguousError,
    LLMProviderCallError,
    LLMProviderConfigurationError,
    LLMProviderModelUnavailableError,
    LLMProviderTemporaryError,
)
from ai_seller_core.dialog.runtime import ModelTurn, ToolCall


def _provider(handler, *, api_key: SecretStr | None = None, **kwargs):
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleProvider(
        client=client,
        base_url="https://llm.example/v1/",
        api_key=api_key or SecretStr("test-secret"),
        model_id="model-a",
        **kwargs,
    )
    return provider, client


@pytest.mark.anyio
async def test_catalog_cache_shares_fetch_and_expires_without_crossing_credentials():
    clock = [0.0]
    requests = []

    async def handler(request):
        assert request.method == "GET" and request.url.path == "/v1/models"
        requests.append(request.headers["Authorization"])
        await asyncio.sleep(0)
        ids = ["model-a", "model-b"] if request.headers["Authorization"] == "Bearer first" else []
        return httpx.Response(200, json={"data": [{"id": name} for name in ids]})

    cache = ModelCatalogCache(ttl_seconds=60, clock=lambda: clock[0])
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:

        def provider(model, key="first"):
            return OpenAICompatibleProvider(
                client=client,
                base_url="https://llm.example/v1",
                api_key=SecretStr(key),
                model_id=model,
                catalog_cache=cache,
            )

        a, b = provider("model-a"), provider("model-b")
        await asyncio.gather(a.ensure_model_available(), b.ensure_model_available())
        assert len(requests) == 1
        clock[0] = 59
        await a.ensure_model_available()
        assert len(requests) == 1
        clock[0] = 60
        await a.ensure_model_available()
        assert len(requests) == 2
        with pytest.raises(LLMProviderModelUnavailableError) as missing:
            await provider("model-a", "second").ensure_model_available()
        assert missing.value.code == "model_unavailable" and missing.value.retryable is False
        assert "second" not in str(missing.value)
        assert len(requests) == 3
        await a.ensure_model_available()
        assert len(requests) == 4


@pytest.mark.anyio
@pytest.mark.parametrize("outage", ["503", "429", "invalid-json", "invalid-models"])
async def test_catalog_outage_is_retryable_and_does_not_cache_model_absence(outage):
    calls = []

    def handler(request):
        calls.append(request.url.path)
        assert request.method == "GET"
        if len(calls) == 1:
            if outage.isdigit():
                return httpx.Response(int(outage))
            if outage == "invalid-json":
                return httpx.Response(200, text="temporarily unavailable")
            return httpx.Response(200, json={"data": [{}]})
        return httpx.Response(200, json={"data": [{"id": "model-a"}]})

    provider, client = _provider(handler)
    async with client:
        with pytest.raises(LLMProviderTemporaryError):
            await provider.ensure_model_available()
        await provider.ensure_model_available()
    assert len(calls) == 2


@pytest.mark.anyio
async def test_catalog_auth_failure_is_configuration_error_not_missing_model():
    provider, client = _provider(lambda request: httpx.Response(401))
    async with client:
        with pytest.raises(LLMProviderConfigurationError) as failure:
            await provider.ensure_model_available()
    assert type(failure.value) is LLMProviderConfigurationError
    assert failure.value.retryable is False


@pytest.mark.anyio
async def test_model_removed_after_catalog_check_invalidates_cached_catalog():
    catalogs = []

    def handler(request):
        if request.method == "GET":
            catalogs.append(request)
            return httpx.Response(200, json={"data": [{"id": "model-a"}]})
        return httpx.Response(404, json={"error": {"code": "model_not_found"}})

    provider, client = _provider(handler)
    async with client:
        await provider.ensure_model_available()
        with pytest.raises(LLMProviderModelUnavailableError):
            await provider.generate(messages=[{"role": "user", "content": "Hi"}], tools=[])
        await provider.ensure_model_available()
    assert len(catalogs) == 2


@pytest.mark.anyio
async def test_catalog_tool_prices_survive_transport_redaction():
    def handler(request):
        body = json.loads(request.content)
        content = json.loads(body["messages"][0]["content"])
        assert content["price"] == "12345.6789"
        assert content["confirmed_at"] == "2026-12-18T09:08:23.123456+00:00"
        assert "999" not in content["description"]
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": "ok"}}],
                "usage": {"prompt_tokens": 5, "completion_tokens": 1},
            },
        )

    provider, client = _provider(handler)
    async with client:
        await provider.generate(
            messages=[
                {
                    "role": "tool",
                    "tool_call_id": "catalog",
                    "content": {
                        "price": "12345.6789",
                        "confirmed_at": "2026-12-18T09:08:23.123456+00:00",
                        "description": "Позвоните +7 (999) 123-45-67",
                    },
                }
            ],
            tools=[],
        )


@pytest.mark.anyio
async def test_list_models_uses_bearer_auth_and_normalizes_models():
    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://llm.example/v1/models"
        assert request.headers["Authorization"] == "Bearer test-secret"
        return httpx.Response(
            200,
            json={
                "data": [
                    {"id": "model-a", "name": "Model A"},
                    {"id": "model-b"},
                    {"id": "model-a", "name": "Duplicate"},
                ]
            },
        )

    provider, client = _provider(handler)
    async with client:
        models = await provider.list_models()

    assert models == [
        {
            "id": "model-a",
            "name": "Model A",
            "provider_metadata": {"id": "model-a", "name": "Model A"},
        },
        {
            "id": "model-b",
            "name": "model-b",
            "provider_metadata": {"id": "model-b"},
        },
    ]


@pytest.mark.anyio
async def test_generate_sends_selected_model_and_parses_usage():
    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://llm.example/v1/chat/completions"
        assert request.headers["Authorization"] == "Bearer test-secret"
        body = json.loads(request.read())
        assert body["model"] == "model-a"
        assert body["stream"] is False
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "role": "assistant",
                            "content": "Ready",
                            "tool_calls": [],
                        }
                    }
                ],
                "usage": {"prompt_tokens": 4, "completion_tokens": 2},
            },
        )

    provider, client = _provider(handler)
    async with client:
        turn = await provider.generate(
            messages=[{"role": "user", "content": "Hello"}],
            tools=[],
        )

    assert turn.text == "Ready"
    assert turn.input_tokens == 4
    assert turn.output_tokens == 2


@pytest.mark.anyio
async def test_provider_model_catalog_uses_oauth_access_token():
    def handler(request: httpx.Request) -> httpx.Response:
        if str(request.url) == "https://auth.example/token":
            assert request.headers["Authorization"] == "Basic client:secret"
            assert parse_qs(request.read().decode("utf-8")) == {"scope": ["scope-name"]}
            assert request.headers["RqUID"]
            return httpx.Response(
                200,
                json={"access_token": "oauth-token", "expires_at": 4_102_444_800},
            )

        assert str(request.url) == "https://llm.example/v1/models"
        assert request.headers["Authorization"] == "Bearer oauth-token"
        return httpx.Response(200, json={"data": [{"id": "model-a"}]})

    provider, client = _provider(
        handler,
        api_key=SecretStr("client:secret"),
        auth_url="https://auth.example/token",
        auth_scope="scope-name",
    )
    async with client:
        models = await provider.list_models()

    assert models == [
        {
            "id": "model-a",
            "name": "model-a",
            "provider_metadata": {"id": "model-a"},
        }
    ]


@pytest.mark.anyio
async def test_rate_limited_completion_is_reported_as_temporary():
    provider, client = _provider(lambda request: httpx.Response(429))
    async with client:
        with pytest.raises(LLMProviderTemporaryError):
            await provider.generate(
                messages=[{"role": "user", "content": "Hello"}],
                tools=[],
            )


@pytest.mark.anyio
async def test_client_error_includes_redacted_provider_diagnostics():
    def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            400,
            json={
                "error": {
                    "code": "invalid_request",
                    "type": "invalid_request_error",
                    "param": "messages",
                    "message": "Rejected Bearer very-secret-token",
                }
            },
            headers={"x-request-id": "req-123"},
        )

    provider, client = _provider(handler)
    async with client:
        with pytest.raises(LLMProviderCallError) as exc_info:
            await provider.generate(
                messages=[{"role": "user", "content": "Hello"}],
                tools=[],
            )

    message = str(exc_info.value)
    assert "HTTP 400" in message
    assert "invalid_request" in message
    assert "invalid_request_error" in message
    assert "messages" in message
    assert "req-123" in message
    assert "very-secret-token" not in message


@pytest.mark.anyio
async def test_count_request_uses_explicit_tokens_count_protocol() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.path == "/v1/tokens/count"
        payload = json.loads(request.content)
        assert payload["model"] == "model-a"
        assert [json.loads(item) for item in payload["input"]] == [
            {"role": "user", "content": "Привет"},
            {
                "name": "lookup",
                "parameters": {"type": "object", "properties": {}},
            },
            {"type": "json_object"},
        ]
        return httpx.Response(
            200,
            json={
                "tokens": [
                    {"tokens": 3},
                    {"tokens": 5},
                    {"tokens": 7},
                ]
            },
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleProvider(
        client=client,
        base_url="https://counter.example/v1",
        tool_protocol="functions",
        token_counter_protocol="tokens_count",
        api_key=SecretStr("test-secret"),
        model_id="model-a",
    )
    async with client:
        count = await provider.count_request(
            messages=[{"role": "user", "content": "Привет"}],
            tools=[
                {
                    "type": "function",
                    "function": {
                        "name": "lookup",
                        "parameters": {"type": "object", "properties": {}},
                    },
                }
            ],
            response_format={"type": "json_object"},
        )

    assert count == 15


@pytest.mark.anyio
async def test_count_request_accepts_tokens_count_array() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json=[
                {"tokens": 3, "characters": 10, "object": "tokens"},
                {"tokens": 5, "characters": 20, "object": "tokens"},
                {"tokens": 7, "characters": 30, "object": "tokens"},
            ],
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleProvider(
        client=client,
        base_url="https://counter.example/v1",
        tool_protocol="functions",
        token_counter_protocol="tokens_count",
        api_key=SecretStr("test-secret"),
        model_id="model-a",
    )
    async with client:
        count = await provider.count_request(
            messages=[
                {"role": "user", "content": "Hi"},
                {"role": "user", "content": "Second"},
                {"role": "user", "content": "Third"},
            ],
            tools=[],
        )

    assert count == 15


@pytest.mark.anyio
async def test_count_request_reports_unexpected_json_type() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json="unexpected")

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleProvider(
        client=client,
        base_url="https://counter.example/v1",
        tool_protocol="functions",
        token_counter_protocol="tokens_count",
        api_key=SecretStr("test-secret"),
        model_id="model-a",
    )
    async with client:
        with pytest.raises(
            LLMProviderAmbiguousError,
            match="invalid token count data \\(top-level JSON type: str\\)",
        ):
            await provider.count_request(
                messages=[{"role": "user", "content": "Hi"}],
                tools=[],
            )


@pytest.mark.anyio
@pytest.mark.parametrize("base_url", ["https://gateway.example/v1", "https://api.giga.chat/v1"])
async def test_count_request_rejects_unconfigured_protocol(base_url) -> None:
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: pytest.fail("Unexpected HTTP"))
    )
    provider = OpenAICompatibleProvider(
        client=client,
        base_url=base_url,
        api_key=SecretStr("test"),
        model_id="any-model",
    )
    async with client:
        with pytest.raises(
            LLMProviderCallError,
            match="not configured for this connection",
        ):
            await provider.count_request(messages=[], tools=[])


@pytest.mark.anyio
@pytest.mark.parametrize("base_url", ["https://gateway.example/v1", "https://api.giga.chat/v1"])
@pytest.mark.parametrize("protocol", ["tools", "functions"])
async def test_tool_protocol_does_not_depend_on_hostname_or_model(base_url, protocol):
    def handler(request):
        body = json.loads(request.content)
        assert ("tools" in body) == (protocol == "tools")
        assert ("functions" in body) == (protocol == "functions")
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": "ok"}}],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        provider = OpenAICompatibleProvider(
            client=client,
            base_url=base_url,
            api_key=SecretStr("test"),
            model_id="GigaChat-3-Lightning",
            tool_protocol=protocol,
        )
        await provider.generate(messages=[], tools=[{"name": "lookup"}])


@pytest.mark.anyio
@pytest.mark.parametrize("base_url", ["https://gateway.example/v1", "https://api.giga.chat/v1"])
@pytest.mark.parametrize("output_format", ["json_object", "json_schema", "json_schema_inline"])
async def test_structured_output_format_is_independent_of_hostname(base_url, output_format):
    async with httpx.AsyncClient() as client:
        provider = OpenAICompatibleProvider(
            client=client,
            base_url=base_url,
            api_key=SecretStr("test"),
            structured_output_format=output_format,
        )
        schema = {"type": "object", "properties": {}}
        response_format = provider.build_structured_output_response_format(schema)
    if output_format == "json_object":
        assert response_format == {"type": "json_object"}
    elif output_format == "json_schema":
        assert response_format == {
            "type": "json_schema",
            "json_schema": {"name": "scenario_result", "schema": schema, "strict": True},
        }
    else:
        assert response_format == {"type": "json_schema", "schema": schema, "strict": True}


@pytest.mark.anyio
async def test_unexpected_function_protocol_is_rejected_instead_of_dropped():
    def handler(request):
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "content": "",
                            "function_call": {"name": "lookup", "arguments": {}},
                        }
                    }
                ],
                "usage": {"prompt_tokens": 2, "completion_tokens": 1},
            },
        )

    provider, client = _provider(handler)
    async with client:
        with pytest.raises(LLMProviderAmbiguousError, match="unexpected function-call"):
            await provider.generate(messages=[], tools=[{"name": "lookup"}])


@pytest.mark.anyio
@pytest.mark.parametrize("protocol", ["tools", "functions"])
async def test_final_response_disables_tool_calls_and_preserves_history(protocol):
    def handler(request):
        body = json.loads(request.content)
        assert "tools" not in body and "functions" not in body
        if protocol == "functions":
            assert body["function_call"] == "none"
            assert body["messages"][-2]["function_call"]["name"] == "knowledge_search"
            assert body["messages"][-2]["functions_state_id"] == "state-1"
            assert body["messages"][-1]["role"] == "function"
        else:
            assert body["tool_choice"] == "none"
            assert body["messages"][-2]["tool_calls"][0]["function"]["name"] == "knowledge.search"
            assert body["messages"][-1]["role"] == "tool"
        assert json.loads(body["messages"][-1]["content"]) == {"chunks": []}
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": "Final answer"}}],
                "usage": {"prompt_tokens": 3, "completion_tokens": 1},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        provider = OpenAICompatibleProvider(
            client=client,
            base_url="https://gateway.example/v1",
            api_key=SecretStr("test"),
            model_id="any-model",
            tool_protocol=protocol,
        )
        turn = await provider.generate(
            messages=[
                {
                    "role": "assistant",
                    "functions_state_id": "state-1",
                    "tool_calls": [
                        {"id": "call-1", "name": "knowledge.search", "arguments": {"query": "q"}}
                    ],
                },
                {"role": "tool", "tool_call_id": "call-1", "content": {"chunks": []}},
            ],
            tools=[],
        )
    assert turn.text == "Final answer"


@pytest.mark.anyio
@pytest.mark.parametrize("arguments", ["not-json", "[]"])
async def test_function_protocol_rejects_malformed_history_before_http(arguments):
    client = httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: pytest.fail("Unexpected HTTP"))
    )
    async with client:
        provider = OpenAICompatibleProvider(
            client=client,
            base_url="https://gateway.example/v1",
            api_key=SecretStr("test"),
            tool_protocol="functions",
            model_id="any-model",
        )
        with pytest.raises(LLMProviderCallError, match="Function-call history"):
            await provider.generate(
                messages=[
                    {
                        "role": "assistant",
                        "tool_calls": [
                            {
                                "id": "call-1",
                                "name": "lookup",
                                "arguments": arguments,
                            }
                        ],
                    }
                ],
                tools=[{"name": "lookup"}],
            )


@pytest.mark.anyio
@pytest.mark.parametrize("settings", [{"tools": []}, {"temperature": "token=private"}])
async def test_provider_reuses_strict_model_settings_contract(settings):
    async with httpx.AsyncClient() as client:
        with pytest.raises(ValueError) as error:
            OpenAICompatibleProvider(
                client=client,
                base_url="https://gateway.example/v1",
                api_key=SecretStr("test"),
                model_settings=settings,
            )
        assert "token=private" not in str(error.value)


@pytest.mark.anyio
async def test_generate_redacts_data_at_provider_boundary() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        assert body["messages"][0]["content"] == (
            "[REDACTED_EMAIL], [REDACTED_PHONE], token=[REDACTED]"
        )
        serialized_tools = json.dumps(body["tools"], ensure_ascii=False)
        assert "buyer@example.com" not in serialized_tools
        assert "token=secret" not in serialized_tools
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"role": "assistant", "content": "ok"}}],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1},
            },
        )

    provider, client = _provider(handler)
    async with client:
        await provider.generate(
            messages=[
                {
                    "role": "user",
                    "content": "buyer@example.com, +7 999 123-45-67, token=secret",
                }
            ],
            tools=[
                {
                    "name": "lookup",
                    "description": "Lookup buyer@example.com",
                    "parameters": {
                        "type": "object",
                        "properties": {
                            "credential": {
                                "type": "string",
                                "default": "token=secret",
                            }
                        },
                    },
                }
            ],
        )


@pytest.mark.anyio
async def test_generate_normalizes_and_parses_tool_calls() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        assert body["tools"] == [
            {
                "type": "function",
                "function": {"name": "lookup", "description": "Look up a value"},
            }
        ]
        assert body["messages"] == [
            {
                "role": "assistant",
                "tool_calls": [
                    {
                        "id": "call-1",
                        "type": "function",
                        "function": {
                            "name": "lookup",
                            "arguments": '{"key":"x"}',
                        },
                    }
                ],
            }
        ]
        return httpx.Response(
            200,
            json={
                "choices": [
                    {
                        "message": {
                            "role": "assistant",
                            "content": None,
                            "tool_calls": [
                                {
                                    "id": "call-2",
                                    "type": "function",
                                    "function": {
                                        "name": "lookup",
                                        "arguments": '{"key":"y"}',
                                    },
                                }
                            ],
                        }
                    }
                ],
                "usage": {"prompt_tokens": 11, "completion_tokens": 3},
            },
        )

    provider, client = _provider(handler)
    async with client:
        result = await provider.generate(
            messages=[
                {
                    "role": "assistant",
                    "tool_calls": [
                        {
                            "id": "call-1",
                            "name": "lookup",
                            "arguments": {"key": "x"},
                        }
                    ],
                }
            ],
            tools=[{"name": "lookup", "description": "Look up a value"}],
        )
    assert result == ModelTurn(
        text=None,
        tool_calls=(ToolCall(name="lookup", arguments={"key": "y"}, call_id="call-2"),),
        input_tokens=11,
        output_tokens=3,
    )


@pytest.mark.anyio
async def test_function_protocol_round_trip_and_counter() -> None:
    requests = []
    state_id = "5961aa77-934c-40ea-9ca4-d07d4b8faf17"

    def handler(request):
        body = json.loads(request.content)
        if request.url.path.endswith("/tokens/count"):
            inputs = [json.loads(value) for value in body["input"]]
            assert inputs == [*requests[-1]["messages"], *requests[-1]["functions"]]
            return httpx.Response(200, json={"tokens": [{"tokens": 7}] * len(inputs)})
        requests.append(body)
        assert "tools" not in body
        assert body["function_call"] == "auto"
        assert body["functions"][0]["name"] == "knowledge_search"
        if len(requests) == 1:
            message = {
                "role": "assistant",
                "content": "",
                "functions_state_id": state_id,
                "function_call": {"name": "knowledge_search", "arguments": {"query": "warm coat"}},
            }
        else:
            assistant, result = body["messages"][-2:]
            assert assistant == {
                "role": "assistant",
                "content": "",
                "functions_state_id": state_id,
                "function_call": {"name": "knowledge_search", "arguments": {"query": "warm coat"}},
            }
            assert result["role"] == "function"
            assert "tool_call_id" not in result
            data = json.loads(result["content"])
            assert data["price"] == "12345.6789"
            assert "999" not in data["description"]
            message = {"role": "assistant", "content": "Done"}
        return httpx.Response(
            200,
            json={
                "choices": [{"message": message}],
                "usage": {"prompt_tokens": 11, "completion_tokens": 3},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        provider = OpenAICompatibleProvider(
            client=client,
            base_url="https://gateway.example/v1",
            tool_protocol="functions",
            token_counter_protocol="tokens_count",
            api_key=SecretStr("test"),
            model_id="any-model",
        )
        tools = [{"name": "knowledge.search", "parameters": {"type": "object"}}]
        messages = [{"role": "user", "content": "Find warm coats"}]
        turn = await provider.generate(messages=messages, tools=tools)
        assert turn.tool_calls[0].name == "knowledge.search"
        assert turn.tool_calls[0].arguments == {"query": "warm coat"}
        assert turn.functions_state_id == state_id
        assert turn.input_tokens == 11
        assert turn.output_tokens == 3
        await provider.count_request(messages=messages, tools=tools)
        call = turn.tool_calls[0]
        messages += [
            {
                "role": "assistant",
                "functions_state_id": turn.functions_state_id,
                "tool_calls": [
                    {"id": call.call_id, "name": call.name, "arguments": call.arguments}
                ],
            },
            {
                "role": "tool",
                "tool_call_id": call.call_id,
                "content": {"price": "12345.6789", "description": "phone +7 999 123-45-67"},
            },
        ]
        turn = await provider.generate(messages=messages, tools=tools)
        assert turn.text == "Done"
        assert turn.tool_calls == ()
        # Count exactly the redacted native representation sent on the second round.
        await provider.count_request(messages=messages, tools=tools)


@pytest.mark.anyio
async def test_native_function_alias_collision_fails_before_network():
    def handler(request):
        pytest.fail("Conflicting aliases must not reach the provider")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        provider = OpenAICompatibleProvider(
            client=client,
            base_url="https://gateway.example/v1",
            tool_protocol="functions",
            token_counter_protocol="tokens_count",
            api_key=SecretStr("test"),
            model_id="any-model",
        )
        with pytest.raises(ValueError, match="aliases must be unique"):
            await provider.generate(
                messages=[],
                tools=[{"name": "knowledge.search"}, {"name": "knowledge_search"}],
            )


@pytest.mark.anyio
@pytest.mark.parametrize("function", [[], {"name": ""}, {"name": "lookup", "arguments": []}])
async def test_function_protocol_rejects_malformed_function_call(function):
    def handler(request):
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"content": "", "function_call": function}}],
                "usage": {"prompt_tokens": 2, "completion_tokens": 1},
            },
        )

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        provider = OpenAICompatibleProvider(
            client=client,
            base_url="https://gateway.example/v1",
            tool_protocol="functions",
            token_counter_protocol="tokens_count",
            api_key=SecretStr("test"),
            model_id="any-model",
        )
        with pytest.raises(LLMProviderAmbiguousError):
            await provider.generate(messages=[], tools=[{"name": "lookup"}])


@pytest.mark.anyio
async def test_generate_forwards_model_settings_and_output_limit() -> None:
    sent_body = None

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal sent_body
        sent_body = json.loads(request.content)
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"role": "assistant", "content": "ok"}}],
                "usage": {"prompt_tokens": 1, "completion_tokens": 1},
            },
        )

    provider, client = _provider(
        handler,
        model_settings={"temperature": 0.2},
        maximum_output_tokens=128,
    )
    async with client:
        await provider.generate(messages=[{"role": "user", "content": "x"}], tools=[])

    assert sent_body is not None
    assert sent_body["temperature"] == 0.2
    assert sent_body["max_tokens"] == 128


@pytest.mark.anyio
async def test_generate_treats_missing_usage_as_ambiguous() -> None:
    provider, client = _provider(
        lambda request: httpx.Response(
            200,
            json={"choices": [{"message": {"role": "assistant", "content": "ok"}}]},
        )
    )
    async with client:
        with pytest.raises(LLMProviderAmbiguousError, match="token usage"):
            await provider.generate(messages=[{"role": "user", "content": "x"}], tools=[])


@pytest.mark.anyio
async def test_generate_retains_ambiguous_after_transport_failure() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out")

    provider, client = _provider(handler)
    async with client:
        with pytest.raises(LLMProviderAmbiguousError, match="transport failure"):
            await provider.generate(messages=[{"role": "user", "content": "x"}], tools=[])
