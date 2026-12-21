from __future__ import annotations

from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from ai_seller_core.dialog import knowledge_search
from ai_seller_core.dialog.runtime import ToolCall
from ai_seller_core.dialog.tool_executor import DEFAULT_TOOL_REGISTRY, ToolRegistry
from ai_seller_core.persistence.catalog_models import KbChunk


class _Audit:
    async def persist(self, _record) -> None:
        return None


def test_knowledge_search_is_registered_in_default_tool_registry() -> None:
    available = DEFAULT_TOOL_REGISTRY.available_tools(
        project_id="project-1", allowed_names=["knowledge.search"]
    )
    assert [item["function"]["name"] for item in available] == ["knowledge.search"]


class _Session:
    def __init__(self, chunks=()) -> None:
        self.chunks = chunks

    async def __aenter__(self):
        return self

    async def __aexit__(self, *_args):
        return None

    @asynccontextmanager
    async def begin(self):
        yield

    async def scalars(self, _statement):
        return SimpleNamespace(all=lambda: self.chunks)

    async def scalar(self, _statement):
        return self.chunks[0].id if self.chunks else None


@pytest.mark.anyio
async def test_knowledge_search_uses_active_generation_billed_embedding_and_scoped_results(
    monkeypatch,
) -> None:
    chunks = [
        KbChunk(
            id="chunk-1",
            project_id="project-1",
            document_id="doc-1",
            chunk_index=0,
            generation_id="generation-1",
            content="Price is 100",
        )
    ]

    def session_factory():
        return _Session(chunks)

    generation = SimpleNamespace(
        id="generation-1",
        model_id="embed-current",
        model_version=1,
        dimension=2,
        status="active",
    )
    monkeypatch.setattr(
        knowledge_search,
        "get_active_knowledge_settings",
        AsyncMock(return_value=SimpleNamespace(active_generation_id="generation-1")),
    )
    monkeypatch.setattr(
        knowledge_search,
        "get_active_knowledge_generation",
        AsyncMock(return_value=generation),
    )
    billed = AsyncMock(
        return_value=SimpleNamespace(response=SimpleNamespace(vectors=((0.1, 0.2),)))
    )
    monkeypatch.setattr(knowledge_search, "run_billed_embedding_call", billed)

    class _VectorStore:
        async def search_knowledge_documents(self, **kwargs):
            assert kwargs == {
                "project_id": "project-1",
                "generation_id": "generation-1",
                "vector": [0.1, 0.2],
                "model_id": "embed-current",
                "model_version": 1,
                "limit": 2,
            }
            return [("chunk-1", 0.91)]

    registry = ToolRegistry()
    executor = knowledge_search.build_knowledge_search_executor(
        session_factory=session_factory,
        embedding_provider_factory=lambda model_id: SimpleNamespace(model_id=model_id),
        search_index=_VectorStore(),
        registry=registry,
    )
    executor._audit_sink = _Audit()
    result = await executor.execute(
        project_id="project-1",
        session_id="session-1",
        call=ToolCall(
            name="knowledge.search",
            arguments={"query": "boots", "top_k": 2},
            call_id="call-1",
        ),
        allowed_names=["knowledge.search"],
    )

    assert result == {
        "chunks": [
            {
                "content": "Price is 100",
                "document_id": "doc-1",
                "chunk_index": 0,
                "score": 0.91,
            }
        ]
    }
    billed.assert_awaited_once()
    assert billed.await_args.kwargs["model_id"] == "embed-current"
    assert billed.await_args.kwargs["price_version"] is None
    assert billed.await_args.kwargs["project_id"] == "project-1"


@pytest.mark.anyio
async def test_knowledge_search_returns_empty_without_active_generation(monkeypatch) -> None:
    monkeypatch.setattr(
        knowledge_search,
        "get_active_knowledge_settings",
        AsyncMock(return_value=None),
    )
    billed = AsyncMock()
    monkeypatch.setattr(knowledge_search, "run_billed_embedding_call", billed)

    class _VectorStore:
        async def search_knowledge_documents(self, **_kwargs):
            pytest.fail("No SearchIndex call expected without an active generation")

    executor = knowledge_search.build_knowledge_search_executor(
        session_factory=lambda: _Session(),
        embedding_provider_factory=lambda _model_id: pytest.fail("No provider expected"),
        search_index=_VectorStore(),
        registry=ToolRegistry(),
    )
    executor._audit_sink = _Audit()
    result = await executor.execute(
        project_id="project-1",
        session_id="session-1",
        call=ToolCall(
            name="knowledge.search",
            arguments={"query": "boots"},
            call_id="call-1",
        ),
        allowed_names=["knowledge.search"],
    )
    assert result == {"outcome": "unavailable", "error_code": "tool_not_ready"}
    billed.assert_not_awaited()


@pytest.mark.anyio
async def test_knowledge_search_ignores_non_active_generation(monkeypatch) -> None:
    monkeypatch.setattr(
        knowledge_search,
        "get_active_knowledge_settings",
        AsyncMock(return_value=SimpleNamespace(active_generation_id="generation-building")),
    )
    monkeypatch.setattr(
        knowledge_search,
        "get_active_knowledge_generation",
        AsyncMock(
            return_value=SimpleNamespace(
                id="generation-building", model_id="embed-current", status="building"
            )
        ),
    )
    billed = AsyncMock()
    monkeypatch.setattr(knowledge_search, "run_billed_embedding_call", billed)

    class _VectorStore:
        async def search_knowledge_documents(self, **_kwargs):
            pytest.fail("No SearchIndex call expected for a non-active generation")

    executor = knowledge_search.build_knowledge_search_executor(
        session_factory=lambda: _Session(),
        embedding_provider_factory=lambda _model_id: pytest.fail("No provider expected"),
        search_index=_VectorStore(),
        registry=ToolRegistry(),
    )
    executor._audit_sink = _Audit()
    result = await executor.execute(
        project_id="project-1",
        session_id="session-1",
        call=ToolCall(
            name="knowledge.search",
            arguments={"query": "boots"},
            call_id="call-1",
        ),
        allowed_names=["knowledge.search"],
    )

    assert result == {"outcome": "unavailable", "error_code": "tool_not_ready"}
    billed.assert_not_awaited()
