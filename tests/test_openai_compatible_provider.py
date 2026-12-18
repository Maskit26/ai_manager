from __future__ import annotations

import json
from urllib.parse import parse_qs

import httpx
import pytest
from pydantic import SecretStr

from ai_seller_core.dialog.openai_compatible_provider import OpenAICompatibleProvider
from ai_seller_core.dialog.provider_errors import (
    LLMProviderAmbiguousError,
    LLMProviderCallError,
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
async def test_count_request_uses_gigachat_tokens_count() -> None:
    async def handler(request: httpx.Request) -> httpx.Response:
        assert request.method == "POST"
        assert request.url.path == "/v1/tokens/count"
        payload = json.loads(request.content)
        assert payload["model"] == "model-a"
        assert [json.loads(item) for item in payload["input"]] == [
            {"role": "user", "content": "Привет"},
            {
                "type": "function",
                "function": {
                    "name": "lookup",
                    "parameters": {"type": "object", "properties": {}},
                },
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
        base_url="https://gigachat.example/v1",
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
async def test_count_request_accepts_gigachat_tokens_count_array() -> None:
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
        base_url="https://gigachat.example/v1",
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
        base_url="https://gigachat.example/v1",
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
async def test_count_request_rejects_non_gigachat_host() -> None:
    provider, client = _provider(lambda request: pytest.fail(f"Unexpected request: {request.url}"))
    async with client:
        with pytest.raises(
            LLMProviderCallError,
            match="only available for GigaChat",
        ):
            await provider.count_request(messages=[], tools=[])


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
