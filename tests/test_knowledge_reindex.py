from __future__ import annotations

import json

import pytest
from httpx import AsyncClient, MockTransport, Response

from ai_seller_core.persistence.knowledge_chunking import split_knowledge_text
from ai_seller_core.persistence.project_deletion import QdrantProjectVectorStore


def test_chunking_prefers_paragraph_boundaries_and_retains_overlap() -> None:
    first_paragraph = "a" * 3_500
    second_paragraph = "b" * 3_500

    chunks = split_knowledge_text(f"{first_paragraph}\n\n{second_paragraph}")

    assert chunks[0] == first_paragraph
    assert chunks[1].startswith("a" * 400)
    assert all(len(chunk) <= 4_000 for chunk in chunks)
    assert "".join(chunks).count("a") >= len(first_paragraph)
    assert "".join(chunks).count("b") >= len(second_paragraph)


def test_chunking_ignores_empty_text_and_trims_single_chunk() -> None:
    assert split_knowledge_text(" \n\t ") == []
    assert split_knowledge_text("  source text  ") == ["source text"]


@pytest.mark.anyio
async def test_qdrant_upsert_preserves_project_and_generation_scope() -> None:
    points = [
        {
            "id": "point-1",
            "vector": [0.1, 0.2],
            "payload": {
                "project_id": "project-1",
                "generation_id": "generation-1",
                "object_type": "kb_chunk",
            },
        }
    ]

    def handler(request) -> Response:
        assert request.method == "PUT"
        assert request.url.path.endswith("/collections/knowledge/points")
        body = json.loads(request.content)
        assert body["points"] == points
        return Response(200, json={"result": {"status": "completed"}})

    async with AsyncClient(transport=MockTransport(handler)) as client:
        store = QdrantProjectVectorStore(
            client,
            qdrant_url="https://qdrant.example",
            collection_name="knowledge",
        )
        await store.upsert_knowledge_points(
            project_id="project-1",
            generation_id="generation-1",
            points=points,
        )


@pytest.mark.anyio
async def test_qdrant_rejects_points_from_another_generation() -> None:
    async with AsyncClient(
        transport=MockTransport(
            lambda request: pytest.fail(f"Unexpected Qdrant request: {request.url}")
        )
    ) as client:
        store = QdrantProjectVectorStore(
            client,
            qdrant_url="https://qdrant.example",
            collection_name="knowledge",
        )
        with pytest.raises(ValueError, match="outside the target generation"):
            await store.upsert_knowledge_points(
                project_id="project-1",
                generation_id="generation-1",
                points=[
                    {
                        "id": "point-1",
                        "vector": [0.1, 0.2],
                        "payload": {
                            "project_id": "project-2",
                            "generation_id": "generation-1",
                            "object_type": "kb_chunk",
                        },
                    }
                ],
            )


@pytest.mark.anyio
async def test_qdrant_search_filters_project_generation_and_chunk_type() -> None:
    def handler(request) -> Response:
        assert request.method == "POST"
        assert request.url.path.endswith("/collections/knowledge/points/search")
        body = json.loads(request.content)
        assert body["filter"]["must"] == [
            {"key": "project_id", "match": {"value": "project-1"}},
            {"key": "generation_id", "match": {"value": "generation-1"}},
            {"key": "object_type", "match": {"value": "kb_chunk"}},
        ]
        assert body["vector"] == [0.1, 0.2]
        assert body["limit"] == 2
        return Response(
            200,
            json={"result": [{"id": "chunk-1", "score": 0.9}]},
        )

    async with AsyncClient(transport=MockTransport(handler)) as client:
        store = QdrantProjectVectorStore(
            client,
            qdrant_url="https://qdrant.example",
            collection_name="knowledge",
        )
        assert await store.search_knowledge_points(
            project_id="project-1",
            generation_id="generation-1",
            vector=[0.1, 0.2],
            limit=2,
        ) == [("chunk-1", 0.9)]


@pytest.mark.anyio
async def test_qdrant_search_rejects_unbounded_limit() -> None:
    async with AsyncClient(
        transport=MockTransport(
            lambda request: pytest.fail(f"Unexpected Qdrant request: {request.url}")
        )
    ) as client:
        store = QdrantProjectVectorStore(
            client,
            qdrant_url="https://qdrant.example",
            collection_name="knowledge",
        )
        with pytest.raises(ValueError, match="limit or vector"):
            await store.search_knowledge_points(
                project_id="project-1",
                generation_id="generation-1",
                vector=[0.1],
                limit=6,
            )
