import httpx
import pytest
from pydantic import SecretStr

from ai_seller_core.core.config import Settings
from ai_seller_core.dialog.llm_node_executor import ProviderLLMNodeExecutor
from ai_seller_core.dialog.resilient_provider import ResilientLLMProvider
from ai_seller_core.jobs import cli, production_handlers


@pytest.mark.anyio
@pytest.mark.parametrize(
    "tool_protocol,structured_output_format,token_counter_protocol",
    [("tools", "json_schema", "disabled"), ("functions", "json_schema_inline", "tokens_count")],
)
async def test_production_provider_factory_uses_resilience_per_model(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path,
    tool_protocol,
    structured_output_format,
    token_counter_protocol,
) -> None:
    captured: dict[str, object] = {}

    def capture_production_handlers(**kwargs: object) -> dict[str, object]:
        captured.update(kwargs)
        return {}

    session_factory = object()
    monkeypatch.setattr(cli, "get_session_factory", lambda: session_factory)
    monkeypatch.setattr(
        "ai_seller_core.jobs.production_handlers.build_production_handlers",
        capture_production_handlers,
    )
    settings = Settings.model_construct(
        app_env="production",
        catalog_upload_storage_root=str(tmp_path / "uploads"),
        llm_base_url="https://llm.example/v1",
        llm_api_key=SecretStr("test-key"),
        llm_auth_url=None,
        llm_auth_scope=None,
        llm_timeout_seconds=10,
        llm_max_output_tokens=256,
        llm_tool_protocol=tool_protocol,
        llm_structured_output_format=structured_output_format,
        llm_token_counter_protocol=token_counter_protocol,
        job_lease_seconds=60,
    )
    max_api_client = httpx.AsyncClient()
    llm_api_client = httpx.AsyncClient()

    try:
        cli.build_handlers(
            settings=settings,
            worker_id="test-worker",
            max_api_client=max_api_client,
            llm_api_client=llm_api_client,
        )

        assert captured["session_factory"] is session_factory
        assert captured["embedding_provider_factory"] is not None
        assert callable(captured["embedding_provider_factory"])

        executor_factory = captured["llm_node_executor_factory"]
        assert callable(executor_factory)
        release_snapshot = {
            "model_settings": {"model_id": "model-a", "temperature": 0.7},
            "model_price_versions": {"model-a": 1},
        }
        first_executor = executor_factory(release_snapshot)
        second_executor = executor_factory(release_snapshot)
        release_snapshot["model_settings"]["temperature"] = 1.4
        assert isinstance(first_executor, ProviderLLMNodeExecutor)
        assert isinstance(second_executor, ProviderLLMNodeExecutor)
        assert captured["session_factory"] is not None
        assert first_executor._session_factory is session_factory
        assert second_executor._session_factory is session_factory
        assert first_executor._session_factory is not None
        assert second_executor._session_factory is not None
        assert first_executor._provider_factory is not None
        assert second_executor._provider_factory is not None

        first_provider = first_executor._provider_factory("model-a")
        second_provider = second_executor._provider_factory("model-a")

        assert isinstance(first_provider, ResilientLLMProvider)
        assert isinstance(second_provider, ResilientLLMProvider)
        assert first_provider.model_id == "model-a"
        assert first_provider.model_settings == {"temperature": 0.7}
        assert first_executor._model_settings == first_provider.model_settings
        assert first_provider.maximum_output_tokens == 256
        assert first_provider._temporary_retries == 1
        assert first_provider._circuit_breaker is second_provider._circuit_breaker
        for provider in (
            first_provider._provider,
            captured["embedding_provider_factory"]("embed-a"),
        ):
            assert provider._tool_protocol == tool_protocol
            assert provider._structured_output_format == structured_output_format
            assert provider._token_counter_protocol == token_counter_protocol
    finally:
        await max_api_client.aclose()
        await llm_api_client.aclose()


@pytest.mark.anyio
async def test_production_handlers_share_v2_factories_with_test_chat(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, object] = {}

    def capture_test_chat_handler(**kwargs: object):
        captured.update(kwargs)

        async def handler(payload: dict[str, object]) -> None:
            return None

        return handler

    def llm_factory(snapshot: dict[str, object]) -> object:
        return object()

    def embedding_factory(model_id: str) -> object:
        return object()

    monkeypatch.setattr(
        production_handlers,
        "build_agent_test_chat_handler",
        capture_test_chat_handler,
    )
    max_api_client = httpx.AsyncClient()

    try:
        production_handlers.build_production_handlers(
            worker_id="test-worker",
            lease_seconds=60,
            max_api_client=max_api_client,
            session_factory=lambda: None,
            llm_node_executor_factory=llm_factory,
            embedding_provider_factory=embedding_factory,
        )
    finally:
        await max_api_client.aclose()

    assert captured["llm_node_executor_factory"] is llm_factory
    assert captured["embedding_provider_factory"] is embedding_factory
