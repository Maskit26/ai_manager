from __future__ import annotations

import json
from contextlib import AbstractAsyncContextManager
from datetime import UTC, datetime
from decimal import Decimal
from types import SimpleNamespace
from typing import Any

import httpx
import pytest
from pydantic import SecretStr

from ai_seller_core.dialog import provider_service
from ai_seller_core.dialog.embedding_provider import EmbeddingResult
from ai_seller_core.dialog.model_contract import (
    InputTokenEstimate,
    ModelSettingsError,
    TokenCounterConfigurationError,
    TokenCounterRegistry,
    infer_model_capabilities,
    validate_model_settings,
)
from ai_seller_core.dialog.openai_compatible_provider import OpenAICompatibleProvider
from ai_seller_core.dialog.provider_errors import (
    LLMProviderAmbiguousError,
    LLMProviderCircuitOpenError,
    LLMProviderModelUnavailableError,
    LLMProviderTemporaryError,
)
from ai_seller_core.dialog.provider_service import (
    PricingConfigurationError,
    ProviderConfigurationError,
    _redact_provider_messages,
    prepare_embedding_call,
    prepare_llm_call,
    run_billed_embedding_call,
    run_billed_llm_call,
)
from ai_seller_core.dialog.resilient_provider import (
    CircuitBreaker,
    ResilientLLMProvider,
)
from ai_seller_core.dialog.runtime import ModelTurn


class _Provider:
    def __init__(self, outcomes: list[ModelTurn | Exception]) -> None:
        self.outcomes = iter(outcomes)
        self.calls = 0

    async def generate(
        self,
        *,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
    ) -> ModelTurn:
        del messages, tools
        self.calls += 1
        outcome = next(self.outcomes)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome


class _Session:
    def __init__(self, result: object) -> None:
        self.result = result

    async def scalar(self, statement: object) -> object:
        del statement
        return self.result

    async def scalars(self, statement: object) -> _ScalarsResult:
        del statement
        return _ScalarsResult(self.result)


class _ScalarsResult:
    def __init__(self, result: object) -> None:
        self.result = result

    def all(self) -> list[object]:
        if self.result is None:
            return []
        return [self.result]


class _SessionContext(AbstractAsyncContextManager["_Session"]):
    def __init__(self, session: _Session) -> None:
        self.session = session

    async def __aenter__(self) -> _Session:
        return self.session

    async def __aexit__(self, *args: object) -> None:
        return None


def _session_factory(result: object) -> Any:
    return lambda: _SessionContext(_Session(result))


class _Counter:
    def __init__(self, value: int) -> None:
        self.value = value

    async def count_request(
        self,
        *,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
        response_format: dict[str, object] | None = None,
    ) -> int:
        assert messages or response_format is not None
        assert tools == []
        return self.value


@pytest.mark.anyio
@pytest.mark.parametrize("kind", ["chat", "embedding"])
async def test_missing_gateway_model_blocks_preflight_and_billing_before_context_check(kind):
    calls = []

    def handler(request):
        calls.append((request.method, request.url.path))
        return httpx.Response(200, json={"data": [{"id": "current-model"}]})

    def forbidden_session():
        pytest.fail("Availability must be checked before token/pricing preflight or reservation")

    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as client:
        real = OpenAICompatibleProvider(
            client=client,
            base_url="https://llm.example/v1",
            api_key=SecretStr("secret"),
            model_id="GigaChat-3-Lightning",
            maximum_output_tokens=16,
            token_counter_protocol="context_budget",
        )
        provider = ResilientLLMProvider(real) if kind == "chat" else real
        with pytest.raises(LLMProviderModelUnavailableError, match="GigaChat-3-Lightning"):
            if kind == "embedding":
                await run_billed_embedding_call(
                    forbidden_session,
                    provider=provider,
                    account_id="account",
                    project_id="project",
                    operation_id="operation",
                    model_id="GigaChat-3-Lightning",
                    price_version=None,
                    texts=["hello"],
                )
            else:
                await run_billed_llm_call(
                    forbidden_session,
                    TokenCounterRegistry(),
                    provider=provider,
                    account_id="account",
                    project_id="project",
                    operation_id="operation",
                    model_id="GigaChat-3-Lightning",
                    price_version=None,
                    model_settings={},
                    maximum_output_tokens=16,
                    messages=[{"role": "user", "content": "Hi"}],
                    tools=[],
                )
    assert calls == [("GET", "/v1/models")]


@pytest.mark.anyio
async def test_context_budget_uses_no_count_endpoint_and_reserves_full_context() -> None:
    from ai_seller_core.persistence.billing_models import LlmModel

    def reject_request(request: httpx.Request) -> httpx.Response:
        pytest.fail(f"Unexpected network request: {request.method} {request.url.path}")

    async with httpx.AsyncClient(transport=httpx.MockTransport(reject_request)) as client:
        provider = OpenAICompatibleProvider(
            client=client,
            base_url="https://provider.example/v1",
            api_key=SecretStr("test-key"),
            model_id="any-model",
            maximum_output_tokens=16,
            token_counter_protocol="context_budget",
        )
        messages = [{"role": "user", "content": "Привет"}]
        count = await provider.count_request(messages=messages, tools=[])
        assert isinstance(count, InputTokenEstimate)
        assert count > len("Привет".encode())
        registry = TokenCounterRegistry()
        registry.register("any-model", provider)
        model = LlmModel(
            model_id="any-model",
            version=1,
            name="Any",
            is_active=True,
            input_price_per_1k=Decimal("1"),
            output_price_per_1k=Decimal("2"),
            capabilities={"context_window_tokens": 4096},
        )
        prepared = await prepare_llm_call(
            _session_factory(model),
            registry,
            model_id="any-model",
            price_version=None,
            model_settings={},
            messages=messages,
            tools=[],
            maximum_output_tokens=16,
        )
    assert prepared.input_tokens == count
    assert prepared.maximum_input_tokens == 4096
    assert prepared.maximum_cost == Decimal("4.13")


@pytest.mark.anyio
async def test_context_budget_requires_advertised_or_configured_context() -> None:
    from ai_seller_core.persistence.billing_models import LlmModel

    model = LlmModel(
        model_id="any-model",
        version=1,
        name="Any",
        is_active=True,
        input_price_per_1k=Decimal("0"),
        output_price_per_1k=Decimal("0"),
        capabilities={},
    )
    registry = TokenCounterRegistry()
    registry.register("any-model", _Counter(InputTokenEstimate(10)))
    with pytest.raises(ProviderConfigurationError, match="requires context_window_tokens"):
        await prepare_llm_call(
            _session_factory(model),
            registry,
            model_id="any-model",
            price_version=None,
            model_settings={},
            messages=[{"role": "user", "content": "hello"}],
            tools=[],
            maximum_output_tokens=16,
        )


def test_context_reservation_covers_a_cheaper_long_context_tier() -> None:
    from ai_seller_core.persistence.billing_models import LlmModel

    model = LlmModel(
        input_price_per_1k=Decimal("10"),
        output_price_per_1k=Decimal("10"),
        long_context_threshold_tokens=100,
        long_context_input_price_per_1k=Decimal("0.01"),
        long_context_output_price_per_1k=Decimal("0.01"),
    )
    assert provider_service._maximum_llm_cost(
        model,
        maximum_input_tokens=4096,
        maximum_output_tokens=10,
    ) == Decimal("1.10")


def test_generic_capabilities_use_all_live_routes_and_ignore_invalid_metadata() -> None:
    assert infer_model_capabilities(
        {
            "providers": [
                {
                    "status": "live",
                    "context_length": 8192,
                    "supports_tools": True,
                    "supported_parameters": ["temperature"],
                },
                {
                    "status": "live",
                    "context_length": 4096,
                    "supports_tools": False,
                    "supported_parameters": ["temperature"],
                },
                {"status": "error", "context_length": 32, "supports_tools": False},
            ],
        }
    ) == {"context_window_tokens": 4096, "tools": False, "temperature": True}
    assert infer_model_capabilities({"type": [], "task": {}, "context_length": True}) == {}
    assert infer_model_capabilities(
        {
            "architecture": {"output_modalities": ["embeddings"]},
            "context_length": 2048,
        }
    ) == {"context_window_tokens": 2048, "embeddings": True}


def test_model_settings_allow_unverified_and_reject_unknown_values() -> None:
    assert validate_model_settings(
        {"temperature": 0.2},
        capabilities={},
    ) == {"temperature": 0.2}

    with pytest.raises(ModelSettingsError, match="does not support temperature"):
        validate_model_settings(
            {"temperature": 0.2},
            capabilities={"temperature": False},
        )

    with pytest.raises(ModelSettingsError, match="Extra inputs are not permitted"):
        validate_model_settings(
            {"temperature": 0.2, "top_p": 0.9},
            capabilities={"temperature": True},
        )


def test_model_settings_accept_only_temperature_when_supported() -> None:
    assert validate_model_settings(
        {"temperature": 0.2},
        capabilities={"temperature": True},
    ) == {"temperature": 0.2}


@pytest.mark.anyio
async def test_resilient_provider_retries_only_confirmed_temporary_rejection() -> None:
    provider = _Provider(
        [
            LLMProviderTemporaryError("rate limited"),
            ModelTurn(text="ok", input_tokens=4, output_tokens=1),
        ]
    )
    resilient = ResilientLLMProvider(
        provider,
        temporary_retries=1,
        retry_delay_seconds=0,
    )

    turn = await resilient.generate(
        messages=[{"role": "user", "content": "hello"}],
        tools=[],
    )

    assert turn.text == "ok"
    assert provider.calls == 2


@pytest.mark.anyio
async def test_resilient_provider_never_retries_ambiguous_call() -> None:
    provider = _Provider([LLMProviderAmbiguousError("timeout")])
    resilient = ResilientLLMProvider(
        provider,
        temporary_retries=3,
        retry_delay_seconds=0,
    )

    with pytest.raises(LLMProviderAmbiguousError, match="timeout"):
        await resilient.generate(
            messages=[{"role": "user", "content": "hello"}],
            tools=[],
        )

    assert provider.calls == 1


@pytest.mark.anyio
async def test_circuit_breaker_blocks_external_call_when_open() -> None:
    provider = _Provider(
        [
            LLMProviderTemporaryError("rate limited"),
            LLMProviderTemporaryError("rate limited"),
            ModelTurn(text="must not run"),
        ]
    )
    resilient = ResilientLLMProvider(
        provider,
        circuit_breaker=CircuitBreaker(failure_threshold=2, recovery_seconds=60),
        temporary_retries=0,
    )

    for _ in range(2):
        with pytest.raises(LLMProviderTemporaryError):
            await resilient.generate(messages=[], tools=[])

    with pytest.raises(LLMProviderCircuitOpenError, match="circuit is open"):
        await resilient.generate(messages=[], tools=[])

    assert provider.calls == 2


@pytest.mark.anyio
async def test_resilient_provider_forwards_exact_token_counter() -> None:
    calls: list[
        tuple[
            list[dict[str, object]],
            list[dict[str, object]],
            dict[str, object] | None,
        ]
    ] = []

    async def count_request(
        *,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
        response_format: dict[str, object] | None = None,
    ) -> int:
        calls.append((messages, tools, response_format))
        return 17

    messages = [{"role": "user", "content": "hello"}]
    tools: list[dict[str, object]] = []
    response_format = {"type": "json_object"}
    resilient = ResilientLLMProvider(SimpleNamespace(count_request=count_request))
    counter = resilient.count_request

    assert counter is not None
    assert (
        await counter(
            messages=messages,
            tools=tools,
            response_format=response_format,
        )
        == 17
    )
    assert calls == [(messages, tools, response_format)]
    assert ResilientLLMProvider(SimpleNamespace()).count_request is None


@pytest.mark.anyio
async def test_preflight_blocks_call_without_exact_counter() -> None:
    with pytest.raises(TokenCounterConfigurationError, match="Exact token counter"):
        await prepare_llm_call(
            _session_factory(None),
            TokenCounterRegistry(),
            model_id="beget/model",
            price_version=1,
            model_settings={},
            messages=[{"role": "user", "content": "hello"}],
            tools=[],
            maximum_output_tokens=100,
        )


@pytest.mark.anyio
async def test_preflight_accepts_pinned_inactive_price_version() -> None:
    counters = TokenCounterRegistry()
    counters.register("beget/model", _Counter(10))
    model = SimpleNamespace(
        is_active=False,
        model_id="beget/model",
        version=1,
        capabilities={"temperature": True},
        input_price_per_1k=Decimal("1.00"),
        output_price_per_1k=Decimal("1.00"),
        long_context_threshold_tokens=None,
        long_context_input_price_per_1k=None,
        long_context_output_price_per_1k=None,
    )

    prepared = await prepare_llm_call(
        _session_factory(model),
        counters,
        model_id="beget/model",
        price_version=1,
        model_settings={},
        messages=[{"role": "user", "content": "hello"}],
        tools=[],
        maximum_output_tokens=100,
    )

    assert prepared.price_version == 1


@pytest.mark.anyio
async def test_preflight_calculates_maximum_cost_from_exact_input_count() -> None:
    counters = TokenCounterRegistry()
    counters.register("beget/model", _Counter(1000))
    model = SimpleNamespace(
        is_active=True,
        model_id="beget/model",
        version=3,
        capabilities={
            "temperature": True,
            "tools": True,
            "context_window_tokens": 4096,
        },
        input_price_per_1k=Decimal("1.00"),
        output_price_per_1k=Decimal("2.00"),
        long_context_threshold_tokens=None,
        long_context_input_price_per_1k=None,
        long_context_output_price_per_1k=None,
    )

    prepared = await prepare_llm_call(
        _session_factory(model),
        counters,
        model_id="beget/model",
        price_version=None,
        model_settings={"temperature": 0.2},
        messages=[{"role": "user", "content": "hello"}],
        tools=[],
        maximum_output_tokens=500,
    )

    assert prepared.price_version == 3
    assert prepared.input_tokens == 1000
    assert prepared.maximum_cost == Decimal("2.00")
    assert prepared.settings == {"temperature": 0.2}


@pytest.mark.anyio
async def test_billed_call_requires_matching_provider_output_cap() -> None:
    provider = _Provider([ModelTurn(text="must not run")])
    provider.model_id = "beget/model"
    provider.maximum_output_tokens = 99
    provider.model_settings = {}

    with pytest.raises(ProviderConfigurationError, match="billed maximum output limit"):
        await run_billed_llm_call(
            _session_factory(None),
            TokenCounterRegistry(),
            provider=provider,
            account_id="account",
            project_id="project",
            operation_id="operation",
            model_id="beget/model",
            price_version=1,
            model_settings={},
            maximum_output_tokens=100,
            messages=[{"role": "user", "content": "hello"}],
            tools=[],
            period_start=datetime.now(UTC),
        )

    assert provider.calls == 0


@pytest.mark.anyio
async def test_billed_call_does_not_invoke_model_with_unsupported_temperature() -> None:
    model = SimpleNamespace(
        model_id="beget/model",
        version=1,
        input_price_per_1k=Decimal("0.50"),
        output_price_per_1k=Decimal("0.06"),
        long_context_threshold_tokens=None,
        long_context_input_price_per_1k=None,
        long_context_output_price_per_1k=None,
        capabilities={"temperature": False, "tools": True, "context_window_tokens": 100},
    )
    provider = _Provider([ModelTurn(text="must not run")])
    provider.model_id = "beget/model"
    provider.maximum_output_tokens = 20
    provider.model_settings = {"temperature": 0.2}
    counters = TokenCounterRegistry()
    counters.register("beget/model", _Counter(10))

    with pytest.raises(ModelSettingsError, match="does not support temperature"):
        await run_billed_llm_call(
            _session_factory(model),
            counters,
            provider=provider,
            account_id="account",
            project_id="project",
            operation_id="operation",
            model_id="beget/model",
            price_version=1,
            model_settings={"temperature": 0.2},
            maximum_output_tokens=20,
            messages=[{"role": "user", "content": "hello"}],
            tools=[],
            period_start=datetime.now(UTC),
        )

    assert provider.calls == 0


@pytest.mark.anyio
async def test_billed_call_does_not_invoke_model_without_tool_support() -> None:
    model = SimpleNamespace(
        model_id="beget/model",
        version=1,
        input_price_per_1k=Decimal("0.50"),
        output_price_per_1k=Decimal("0.06"),
        long_context_threshold_tokens=None,
        long_context_input_price_per_1k=None,
        long_context_output_price_per_1k=None,
        capabilities={"temperature": True, "tools": False, "context_window_tokens": 100},
    )
    provider = _Provider([ModelTurn(text="must not run")])
    provider.model_id = "beget/model"
    provider.maximum_output_tokens = 20
    provider.model_settings = {}
    counters = TokenCounterRegistry()
    counters.register("beget/model", _Counter(10))

    with pytest.raises(ModelSettingsError, match="does not support tools"):
        await run_billed_llm_call(
            _session_factory(model),
            counters,
            provider=provider,
            account_id="account",
            project_id="project",
            operation_id="operation",
            model_id="beget/model",
            price_version=1,
            model_settings={},
            maximum_output_tokens=20,
            messages=[{"role": "user", "content": "hello"}],
            tools=[{"type": "function", "function": {"name": "lookup"}}],
            period_start=datetime.now(UTC),
        )

    assert provider.calls == 0


@pytest.mark.anyio
async def test_openai_compatible_provider_parses_embedding_vectors_and_usage() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        assert request.url.path == "/v1/embeddings"
        assert request.headers["Authorization"] == "Bearer test-secret"
        body = json.loads(request.content)
        assert body == {"model": "test-embedding", "input": ["one", "two"]}
        return httpx.Response(
            200,
            json={
                "data": [
                    {"index": 0, "embedding": [0.1, 0.2]},
                    {"index": 1, "embedding": [0.3, 0.4]},
                ],
                "usage": {"prompt_tokens": 7},
            },
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleProvider(
        client=client,
        base_url="https://llm.example/v1/",
        api_key=SecretStr("test-secret"),
        model_id="test-embedding",
    )

    async with client:
        result = await provider.embed(texts=["one", "two"])

    assert result.vectors == ((0.1, 0.2), (0.3, 0.4))
    assert result.input_tokens == 7


@pytest.mark.anyio
async def test_openai_compatible_provider_redacts_embedding_inputs() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        body = json.loads(request.content)
        assert body["input"] == ["[REDACTED_EMAIL], [REDACTED_PHONE], token=[REDACTED]"]
        return httpx.Response(
            200,
            json={
                "data": [{"index": 0, "embedding": [0.1]}],
                "usage": {"prompt_tokens": 3},
            },
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleProvider(
        client=client,
        base_url="https://llm.example/v1/",
        api_key=SecretStr("test-secret"),
        model_id="test-embedding",
    )

    async with client:
        await provider.embed(texts=["buyer@example.com, +7 999 123-45-67, token=secret"])


@pytest.mark.anyio
async def test_openai_compatible_provider_uses_oauth_for_embeddings() -> None:
    def handler(request: httpx.Request) -> httpx.Response:
        if request.url.host == "auth.example":
            assert request.headers["Authorization"] == "Basic client:secret"
            assert request.content.decode("utf-8") == "scope=scope-name"
            assert request.headers["RqUID"]
            return httpx.Response(
                200,
                json={"access_token": "oauth-token", "expires_at": 4_102_444_800},
            )

        assert request.url.path == "/v1/embeddings"
        assert request.headers["Authorization"] == "Bearer oauth-token"
        return httpx.Response(
            200,
            json={
                "data": [{"index": 0, "embedding": [0.1, 0.2]}],
                "usage": {"prompt_tokens": 2},
            },
        )

    client = httpx.AsyncClient(transport=httpx.MockTransport(handler))
    provider = OpenAICompatibleProvider(
        client=client,
        base_url="https://llm.example/v1/",
        api_key=SecretStr("client:secret"),
        model_id="embedding-model",
        auth_url="https://auth.example/token",
        auth_scope="scope-name",
    )
    async with client:
        result = await provider.embed(texts=["hello"])

    assert result.vectors == ((0.1, 0.2),)
    assert result.input_tokens == 2


@pytest.mark.anyio
async def test_embedding_preflight_redacts_and_calculates_maximum_cost() -> None:
    model = SimpleNamespace(
        model_id="beget/embedding",
        version=2,
        is_active=True,
        input_price_per_1k=Decimal("0.50"),
        output_price_per_1k=Decimal("0.00"),
        long_context_threshold_tokens=None,
        long_context_input_price_per_1k=None,
        long_context_output_price_per_1k=None,
        capabilities={"embeddings": True, "context_window_tokens": 100},
    )

    safe_texts, prepared = await prepare_embedding_call(
        _session_factory(model),
        model_id="beget/embedding",
        price_version=None,
        texts=["Contact buyer@example.com"],
    )

    assert prepared.price_version == 2
    assert safe_texts == ["Contact [REDACTED_EMAIL]"]
    assert prepared.maximum_input_tokens == 100
    assert prepared.maximum_cost == Decimal("0.05")


@pytest.mark.anyio
async def test_billed_llm_call_uses_provider_reported_input_tokens(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    model = SimpleNamespace(
        model_id="beget/model",
        version=1,
        input_price_per_1k=Decimal("0.50"),
        output_price_per_1k=Decimal("0.06"),
        long_context_threshold_tokens=None,
        long_context_input_price_per_1k=None,
        long_context_output_price_per_1k=None,
        capabilities={"tools": True, "context_window_tokens": 100},
    )
    provider = _Provider([ModelTurn(text="answer", input_tokens=11, output_tokens=4)])
    provider.model_id = "beget/model"
    provider.maximum_output_tokens = 20
    provider.model_settings = {}
    captured: dict[str, object] = {}

    async def fake_handoff(session_factory: object, **kwargs: object) -> SimpleNamespace:
        del session_factory
        captured["maximum_cost"] = kwargs["maximum_cost"]
        provider_result = await kwargs["provider_call"]()
        captured["input_tokens"] = provider_result.input_tokens
        captured["output_tokens"] = provider_result.output_tokens
        return SimpleNamespace(response=provider_result.response)

    monkeypatch.setattr(provider_service, "run_llm_handoff", fake_handoff)
    counters = TokenCounterRegistry()
    counters.register("beget/model", _Counter(10))

    result = await run_billed_llm_call(
        _session_factory(model),
        counters,
        provider=provider,
        account_id="account",
        project_id="project",
        operation_id="operation",
        model_id="beget/model",
        price_version=1,
        model_settings={},
        maximum_output_tokens=20,
        messages=[{"role": "user", "content": "hello"}],
        tools=[],
        period_start=datetime.now(UTC),
    )

    assert result.response.text == "answer"
    assert captured["input_tokens"] == 11
    assert captured["output_tokens"] == 4
    assert captured["maximum_cost"] > Decimal("0")


@pytest.mark.anyio
async def test_billed_embedding_uses_provider_usage_under_reserved_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    model = SimpleNamespace(
        version=1,
        is_active=True,
        input_price_per_1k=Decimal("0.50"),
        output_price_per_1k=Decimal("0.00"),
        long_context_threshold_tokens=None,
        long_context_input_price_per_1k=None,
        long_context_output_price_per_1k=None,
        capabilities={"embeddings": True, "context_window_tokens": 100},
    )

    class _EmbeddingProvider:
        model_id = "beget/embedding"

        async def embed(self, *, texts: list[str]) -> EmbeddingResult:
            assert texts == ["hello"]
            return EmbeddingResult(vectors=((0.1, 0.2),), input_tokens=7)

    captured: dict[str, object] = {}

    async def fake_handoff(session_factory: object, **kwargs: object) -> SimpleNamespace:
        del session_factory
        captured["maximum_cost"] = kwargs["maximum_cost"]
        provider_result = await kwargs["provider_call"]()
        captured["input_tokens"] = provider_result.input_tokens
        return SimpleNamespace(response=provider_result.response)

    monkeypatch.setattr(provider_service, "run_llm_handoff", fake_handoff)
    result = await run_billed_embedding_call(
        _session_factory(model),
        provider=_EmbeddingProvider(),
        account_id=None,
        project_id="project",
        operation_id="operation",
        model_id="beget/embedding",
        price_version=None,
        texts=["hello"],
    )

    assert result.response.input_tokens == 7
    assert captured["input_tokens"] == 7
    assert captured["maximum_cost"] == Decimal("0.05")


@pytest.mark.anyio
async def test_embedding_preflight_rejects_inactive_price_version() -> None:
    model = SimpleNamespace(
        model_id="beget/embedding",
        version=1,
        is_active=False,
        input_price_per_1k=Decimal("0.50"),
        output_price_per_1k=Decimal("0.00"),
        long_context_threshold_tokens=None,
        long_context_input_price_per_1k=None,
        long_context_output_price_per_1k=None,
        capabilities={"embeddings": True, "context_window_tokens": 100},
    )

    with pytest.raises(PricingConfigurationError, match="not active"):
        await prepare_embedding_call(
            _session_factory(model),
            model_id="beget/embedding",
            price_version=1,
            texts=["hello"],
        )


def test_provider_messages_are_redacted_before_dispatch() -> None:
    messages = _redact_provider_messages(
        [
            {"role": "user", "content": "Email buyer@example.com, token=secret"},
            {
                "role": "tool",
                "content": {"phone": "+7 999 123-45-67"},
                "tool_call_id": "call-1",
            },
        ]
    )

    assert messages[0]["content"] == "Email [REDACTED_EMAIL], token=[REDACTED]"
    assert messages[1]["content"] == {"phone": "[REDACTED]"}


def test_gigachat_embedding_usage_is_summed_after_input_validation():
    from ai_seller_core.dialog.embedding_provider import _parse_embedding

    result = _parse_embedding(
        {
            "data": [
                {"index": 1, "embedding": [0.0, 1.0], "usage": {"prompt_tokens": 4}},
                {"index": 0, "embedding": [1.0, 0.0], "usage": {"prompt_tokens": 3}},
            ]
        },
        expected_count=2,
    )
    assert result.vectors == ((1.0, 0.0), (0.0, 1.0))
    assert result.input_tokens == 7


@pytest.mark.parametrize("usage", [None, {}, {"prompt_tokens": True}, {"prompt_tokens": -1}])
def test_gigachat_embedding_missing_usage_is_not_estimated(usage):
    from ai_seller_core.dialog.embedding_provider import (
        LLMProviderAmbiguousError,
        _parse_embedding,
    )

    with pytest.raises(LLMProviderAmbiguousError):
        _parse_embedding(
            {
                "data": [
                    {"index": 0, "embedding": [1.0], "usage": {"prompt_tokens": 3}},
                    {"index": 1, "embedding": [2.0], "usage": usage},
                ]
            },
            expected_count=2,
        )


def test_provider_http_payloads_exclude_contact_sources():
    import asyncio
    import json

    import httpx
    from pydantic import SecretStr

    from ai_seller_core.dialog.openai_compatible_provider import OpenAICompatibleProvider

    async def verify():
        marker = "НераспознаваемыеДанныеФормы987"
        profile = {
            "name": marker,
            "phone": "+79123456789",
            "email": "buyer@example.org",
            "unknown_extra": marker + "_extra",
        }
        requests = []

        def external(request):
            body = json.loads(request.content)
            requests.append(body)
            if request.url.path.endswith("/tokens/count"):
                return httpx.Response(200, json={"tokens": [{"tokens": 1} for _ in body["input"]]})
            if request.url.path.endswith("/embeddings"):
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            {"index": i, "embedding": [1.0, 0.0]} for i in range(len(body["input"]))
                        ],
                        "usage": {"prompt_tokens": 1},
                    },
                )
            return httpx.Response(
                200,
                json={
                    "choices": [{"message": {"role": "assistant", "content": "Hello"}}],
                    "usage": {"prompt_tokens": 1, "completion_tokens": 1},
                },
            )

        messages = [
            {"role": "user", "content": marker, "source": "customer_collection"},
            {
                "role": "assistant",
                "content": json.dumps({"customer_profile": profile}, ensure_ascii=False),
            },
            {"role": "user", "content": "Ordinary business input"},
        ]
        async with httpx.AsyncClient(transport=httpx.MockTransport(external)) as client:
            provider = OpenAICompatibleProvider(
                client=client,
                base_url="https://privacy.invalid/v1",
                api_key=SecretStr("ephemeral-privacy-key"),
                model_id="privacy-model",
                token_counter_protocol="tokens_count",
            )
            await provider.generate(messages=messages, tools=[])
            await provider.count_request(messages=messages, tools=[])
            await provider.embed(
                texts=[
                    json.dumps({"source": "customer_collection", **profile}, ensure_ascii=False),
                    "business",
                ]
            )
        captured = json.dumps(requests, ensure_ascii=False)
        assert len(requests) == 3 and "Ordinary business input" in captured
        for value in (marker, profile["phone"], profile["email"]):
            assert value not in captured

    asyncio.run(verify())
