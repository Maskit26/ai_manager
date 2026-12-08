import json

import httpx
import pytest
from pydantic import SecretStr

from ai_seller_core.dialog.beget_provider import BegetOpenAIProvider
from ai_seller_core.dialog.runtime import ModelTurn, ToolCall
from ai_seller_core.persistence.llm_handoff_service import (
    LLMProviderAmbiguousError,
    LLMProviderCallError,
)


def _provider(handler) -> tuple[BegetOpenAIProvider, httpx.AsyncClient]:
    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = BegetOpenAIProvider(
        client=client,
        base_url="https://api-llm.beget.com/v1/",
        api_key=SecretStr("test-secret"),
        model_id="test-model",
    )
    return provider, client


@pytest.mark.anyio
async def test_generate_uses_non_streaming_openai_chat_request_and_parses_usage() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://api-llm.beget.com/v1/chat/completions"
        assert request.headers["Authorization"] == "Bearer test-secret"
        body = json.loads(request.content)
        assert body["model"] == "test-model"
        assert body["messages"] == [{"role": "user", "content": "Привет"}]
        assert body["stream"] is False
        return httpx.Response(
            200,
            json={
                "choices": [{"message": {"role": "assistant", "content": "Здравствуйте"}}],
                "usage": {"prompt_tokens": 8, "completion_tokens": 4},
            },
        )

    provider, client = _provider(handler)
    async with client:
        result = await provider.generate(
            messages=[{"role": "user", "content": "Привет"}],
            tools=[],
        )
    assert result == ModelTurn(
        text="Здравствуйте",
        input_tokens=8,
        output_tokens=4,
    )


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
                    "content": ("buyer@example.com, +7 999 123-45-67, token=secret"),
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
async def test_generate_normalizes_internal_tool_calls_and_parses_provider_tool_calls() -> None:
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
                        "function": {"name": "lookup", "arguments": '{"key":"x"}'},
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
async def test_generate_treats_provider_rejection_as_definitive() -> None:
    provider, client = _provider(lambda request: httpx.Response(400))
    async with client:
        with pytest.raises(LLMProviderCallError, match="HTTP 400"):
            await provider.generate(messages=[{"role": "user", "content": "x"}], tools=[])


@pytest.mark.anyio
async def test_generate_marks_rate_limit_as_safe_temporary_rejection() -> None:
    provider, client = _provider(lambda request: httpx.Response(429))
    async with client:
        with pytest.raises(LLMProviderCallError, match="rate-limited"):
            await provider.generate(messages=[{"role": "user", "content": "x"}], tools=[])


@pytest.mark.anyio
async def test_generate_forwards_validated_temperature_setting() -> None:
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

    transport = httpx.MockTransport(handler)
    client = httpx.AsyncClient(transport=transport)
    provider = BegetOpenAIProvider(
        client=client,
        base_url="https://api-llm.beget.com/v1/",
        api_key=SecretStr("test-secret"),
        model_id="test-model",
        model_settings={"temperature": 0.2},
        maximum_output_tokens=128,
    )
    async with client:
        await provider.generate(messages=[{"role": "user", "content": "x"}], tools=[])

    assert sent_body is not None
    assert sent_body["temperature"] == 0.2
    assert sent_body["max_tokens"] == 128


@pytest.mark.anyio
async def test_generate_retains_ambiguous_provider_outcomes() -> None:
    provider, client = _provider(lambda request: httpx.Response(503))
    async with client:
        with pytest.raises(LLMProviderAmbiguousError, match="HTTP 503"):
            await provider.generate(messages=[{"role": "user", "content": "x"}], tools=[])


@pytest.mark.anyio
async def test_generate_retains_reservation_after_transport_timeout() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        raise httpx.ReadTimeout("timed out")

    provider, client = _provider(handler)
    async with client:
        with pytest.raises(LLMProviderAmbiguousError, match="transport failure"):
            await provider.generate(messages=[{"role": "user", "content": "x"}], tools=[])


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
