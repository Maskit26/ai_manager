import json
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from pydantic import SecretStr, ValidationError

from ai_seller_core.core.config import Settings
from ai_seller_core.persistence.meilisearch import MeilisearchIndex, embedding_space
from ai_seller_core.persistence.search_index import (
    ConfirmedProjectCleanup,
    SearchIndexCleanupError,
    SearchIndexOperationError,
)


@pytest.mark.anyio
async def test_sql_purge_accepts_only_confirmed_external_cleanup():
    confirmed = ConfirmedProjectCleanup({"done"})
    await confirmed.delete_project_documents("done")
    with pytest.raises(SearchIndexCleanupError):
        await confirmed.delete_project_documents("pending")


@pytest.mark.anyio
async def test_scheduler_waits_for_engine_without_open_sql_transaction(monkeypatch):
    from ai_seller_core.jobs import project_deletion_scheduler as scheduler

    class Session:
        in_transaction = False

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            pass

        @asynccontextmanager
        async def begin(self):
            assert not self.in_transaction
            self.in_transaction = True
            try:
                yield
            finally:
                self.in_transaction = False

    session = Session()

    async def external_delete(project_id):
        assert project_id == "a"
        assert not session.in_transaction

    async def sql_purge(db, confirmation, **kwargs):
        assert db.in_transaction
        await confirmation.delete_project_documents("a")
        return 1

    @asynccontextmanager
    async def db_lifespan(_settings):
        yield

    @asynccontextmanager
    async def search_lifespan(_settings):
        yield SimpleNamespace(delete_project_documents=external_delete)

    monkeypatch.setattr(scheduler, "get_settings", lambda: configured())
    monkeypatch.setattr(scheduler, "cleanup_project_uploads", AsyncMock())

    @asynccontextmanager
    async def guard(*args, **kwargs):
        yield

    monkeypatch.setattr(scheduler, "project_search_guard", guard)
    monkeypatch.setattr(scheduler, "database_lifespan", db_lifespan)
    monkeypatch.setattr(scheduler, "search_index_lifespan", search_lifespan)
    monkeypatch.setattr(scheduler, "SessionFactory", lambda: session)
    monkeypatch.setattr(scheduler, "projects_due_for_search_cleanup", AsyncMock(return_value=["a"]))
    monkeypatch.setattr(scheduler, "purge_due_project_deletions", sql_purge)
    for name in (
        "reconcile_expired_reservations",
        "purge_expired_test_sessions",
        "purge_expired_idempotency_records",
    ):
        monkeypatch.setattr(scheduler, name, AsyncMock(return_value=0))
    monkeypatch.setattr(scheduler, "purge_expired_activity", AsyncMock(return_value=(0, 0, 0)))
    assert await scheduler.run_once() == (1, (0, 0, 0))


def configured(**changes):
    values = Settings().model_dump()
    values.update(
        {
            "meilisearch_url": "http://127.0.0.1:7700",
            "meilisearch_api_key": SecretStr("test-write-key"),
            "meilisearch_search_api_key": SecretStr("test-search-key"),
            **changes,
        }
    )
    return Settings(_env_file=None, **values)


@pytest.mark.parametrize(
    "changes",
    [
        {"meilisearch_api_key": None},
        {"meilisearch_url": "http://public.example"},
        {"meilisearch_url": "https://example.com/internal"},
        {"meilisearch_url": "https://user:password@example.com"},
        {"meilisearch_index_products": "bad/index"},
        {"meilisearch_index_products": "kb_chunks"},
    ],
)
def test_invalid_search_configuration(changes):
    with pytest.raises(ValidationError):
        configured(**changes)


def test_model_spaces_separate_model_identity_version_and_dimension():
    assert (
        len(
            {
                embedding_space("a", 1, 2),
                embedding_space("b", 1, 2),
                embedding_space("a", 2, 2),
                embedding_space("a", 1, 3),
            }
        )
        == 4
    )


@pytest.mark.anyio
@pytest.mark.parametrize("vector", [[], [float("nan")], [float("inf")], [False], [0.0]])
async def test_invalid_query_vector_never_calls_engine(vector):
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: pytest.fail("Invalid query must not reach engine"))
    ) as client:
        index = MeilisearchIndex(client, configured())
        with pytest.raises(ValueError):
            await index.search_knowledge_documents(
                project_id="a",
                generation_id="g",
                model_id="m",
                model_version=1,
                vector=vector,
                limit=1,
            )


@pytest.mark.anyio
async def test_search_uses_read_key_and_server_scope_and_rejects_foreign_results():
    project = 'a" OR project_id = "b'

    def respond(request):
        assert request.headers["authorization"] == "Bearer test-search-key"
        body = json.loads(request.content)
        assert body["filter"] == (
            f'project_id = {json.dumps(project)} AND generation_id = "g" '
            'AND object_type = "kb_chunk"'
        )
        return httpx.Response(
            200,
            json={
                "hits": [
                    {
                        "project_id": "b",
                        "generation_id": "g",
                        "object_type": "kb_chunk",
                        "chunk_id": "private",
                        "_rankingScore": 1,
                    }
                ]
            },
        )

    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:7700",
        transport=httpx.MockTransport(respond),
    ) as client:
        index = MeilisearchIndex(client, configured())
        with pytest.raises(SearchIndexOperationError, match="out-of-scope"):
            await index.search_knowledge_documents(
                project_id=project,
                generation_id="g",
                model_id="m",
                model_version=1,
                vector=[1.0],
                limit=1,
            )


@pytest.mark.anyio
async def test_cross_project_upsert_is_rejected_before_network():
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _: pytest.fail("Foreign document must not reach engine")
        )
    ) as client:
        index = MeilisearchIndex(client, configured())
        with pytest.raises(ValueError, match="trusted scope"):
            await index.upsert_knowledge_documents(
                project_id="a",
                generation_id="g",
                model_id="m",
                model_version=1,
                documents=[
                    {
                        "id": "1",
                        "vector": [1.0],
                        "payload": {
                            "project_id": "b",
                            "generation_id": "g",
                            "object_type": "kb_chunk",
                        },
                    }
                ],
            )


@pytest.mark.anyio
async def test_failed_async_cleanup_cannot_be_reported_as_success():
    calls = []

    def respond(request):
        calls.append(request.url.path)
        if request.method == "POST":
            assert json.loads(request.content) == {"filter": 'project_id = "a"'}
            return httpx.Response(202, json={"taskUid": 12, "status": "enqueued"})
        return httpx.Response(200, json={"status": "failed"})

    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:7700",
        transport=httpx.MockTransport(respond),
    ) as client:
        with pytest.raises(SearchIndexCleanupError):
            await MeilisearchIndex(client, configured()).delete_project_documents("a")
    assert calls == ["/indexes/products/documents/delete", "/tasks/12"]


@pytest.mark.anyio
async def test_readiness_keeps_management_available_during_search_outage(monkeypatch):
    from ai_seller_core.api import health
    from ai_seller_core.main import app

    monkeypatch.setattr(health, "_check_postgresql", AsyncMock(return_value="ok"))
    monkeypatch.setattr(
        app.state,
        "search_index",
        SimpleNamespace(
            check=AsyncMock(side_effect=SearchIndexOperationError("unavailable")),
        ),
        raising=False,
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://test",
    ) as client:
        response = await client.get("/ready")
    assert response.status_code == 200
    assert response.json() == {
        "status": "degraded",
        "checks": {"postgresql": "ok", "meilisearch": "unavailable"},
    }


def test_production_worker_factory_wires_same_index_into_reindex_and_llm_tools(monkeypatch):
    from ai_seller_core.jobs import cli, production_handlers

    captured = {}
    monkeypatch.setattr(cli, "get_session_factory", lambda: object())

    def capture(**kwargs):
        captured.update(kwargs)
        return {}

    monkeypatch.setattr(production_handlers, "build_production_handlers", capture)
    index = object()
    settings = configured().model_copy(update={"app_env": "production"})
    cli.build_handlers(
        settings=settings,
        worker_id="test",
        max_api_client=None,
        llm_api_client=None,
        knowledge_search_index=index,
    )
    assert captured["knowledge_search_index"] is index
    executor = captured["llm_node_executor_factory"]({"model_settings": {}})
    tools = executor._tools.available_tools(project_id="a", allowed_names=["knowledge.search"])
    assert tools[0]["function"]["name"] == "knowledge.search"


@pytest.mark.anyio
async def test_runtime_cannot_provision_global_settings():
    async with httpx.AsyncClient(
        transport=httpx.MockTransport(
            lambda _: pytest.fail("Runtime must not send administrative requests")
        )
    ) as client:
        index = MeilisearchIndex(client, configured())
        with pytest.raises(SearchIndexOperationError, match="administrative"):
            await index.provision()
        with pytest.raises(SearchIndexOperationError, match="administration"):
            await index.provision_space(
                index=index.products, model_id="m", model_version=1, dimension=2
            )


@pytest.mark.anyio
async def test_unregistered_space_never_updates_settings():
    calls = []

    def respond(request):
        calls.append(request.method)
        return httpx.Response(200, json={})

    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:7700", transport=httpx.MockTransport(respond)
    ) as client:
        index = MeilisearchIndex(client, configured())
        with pytest.raises(SearchIndexOperationError, match="administration"):
            await index.require_embedding_space(model_id="m", model_version=1)
    assert calls == ["GET"]


@pytest.mark.anyio
async def test_timeout_preserves_task_uid_for_resume():
    from ai_seller_core.persistence.search_index import SearchTaskPendingError

    def respond(_request):
        return httpx.Response(200, json={"uid": 42, "indexUid": "products", "status": "processing"})

    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:7700", transport=httpx.MockTransport(respond)
    ) as client:
        index = MeilisearchIndex(client, configured(meilisearch_task_timeout_seconds=0.01))
        with pytest.raises(SearchTaskPendingError) as error:
            await index.wait_task(42, index_uid="products")
        assert error.value.task_uid == 42 and index.metrics["polls"] >= 1


@pytest.mark.anyio
async def test_invalid_receipt_or_failed_task_never_succeeds():
    from ai_seller_core.persistence.search_index import (
        SearchSubmissionAmbiguousError,
        SearchTaskFailedError,
    )

    def respond(_request):
        return httpx.Response(
            200,
            json={
                "uid": 42,
                "indexUid": "products",
                "status": "failed",
                "error": {"code": "invalid_vectors_dimensions", "message": "supplier-secret"},
            },
        )

    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:7700", transport=httpx.MockTransport(respond)
    ) as client:
        index = MeilisearchIndex(client, configured())
        with pytest.raises(SearchSubmissionAmbiguousError):
            index.task_uid({"taskUid": True})
        with pytest.raises(SearchTaskFailedError) as error:
            await index.wait_task(42, index_uid="products")
        assert error.value.code == "invalid_vectors_dimensions" and "supplier-secret" not in str(
            error.value
        )
        with pytest.raises(SearchIndexOperationError):
            await index.poll_task(42, index_uid="wrong-index")


@pytest.mark.anyio
async def test_write_transport_error_is_ambiguous_without_body_or_secret():
    from ai_seller_core.persistence.search_index import SearchSubmissionAmbiguousError

    def respond(request):
        raise httpx.ReadTimeout("supplier-secret Bearer token", request=request)

    async with httpx.AsyncClient(
        base_url="http://127.0.0.1:7700", transport=httpx.MockTransport(respond)
    ) as client:
        index = MeilisearchIndex(client, configured())
        with pytest.raises(SearchSubmissionAmbiguousError) as error:
            await index._request("POST", "indexes/products/documents", body=[])
        assert "supplier-secret" not in str(error.value) and "test-write-key" not in str(
            error.value
        )


@pytest.mark.parametrize(
    "changes",
    [
        {"meilisearch_search_api_key": None},
        {"meilisearch_max_connections": 1, "meilisearch_max_keepalive_connections": 2},
        {"meilisearch_filterable_product_attributes": ["color", "color"]},
        {"meilisearch_filterable_product_attributes": ["*"]},
    ],
)
def test_runtime_configuration_rejects_broad_or_missing_permissions(changes):
    with pytest.raises(ValidationError):
        configured(**changes)
