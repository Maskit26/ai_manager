from __future__ import annotations

import hashlib
from collections.abc import Callable

from pydantic import Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ai_seller_core.dialog.embedding_provider import EmbeddingProvider
from ai_seller_core.dialog.provider_service import run_billed_embedding_call
from ai_seller_core.dialog.tool_executor import (
    DEFAULT_TOOL_REGISTRY,
    DatabaseToolAuditSink,
    RegisteredToolExecutor,
    StrictToolArguments,
    ToolContext,
    ToolDefinition,
    ToolExecutionError,
    ToolRegistry,
)
from ai_seller_core.persistence.catalog_models import KbChunk, KbDocument, KnowledgeGeneration
from ai_seller_core.persistence.knowledge_service import (
    get_active_knowledge_generation,
    get_active_knowledge_settings,
)
from ai_seller_core.persistence.models import Project
from ai_seller_core.persistence.safe_json import redact_sensitive_data
from ai_seller_core.persistence.search_index import ProjectSearchIndex


class KnowledgeSearchArguments(StrictToolArguments):
    query: str = Field(min_length=1, max_length=4000)
    top_k: int = Field(default=5, ge=1, le=5)


def build_knowledge_search_executor(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    embedding_provider_factory: Callable[[str], EmbeddingProvider],
    search_index: ProjectSearchIndex | None,
    registry: ToolRegistry | None = None,
) -> RegisteredToolExecutor:
    selected_registry = registry or ToolRegistry()

    async def ready(context: ToolContext) -> bool:
        if search_index is None:
            return False
        async with session_factory() as session, session.begin():
            settings = await get_active_knowledge_settings(session, project_id=context.project_id)
            if settings is None or settings.active_generation_id is None:
                return False
            generation = await get_active_knowledge_generation(
                session,
                project_id=context.project_id,
                generation_id=settings.active_generation_id,
            )
            if (
                generation is None
                or generation.status != "active"
                or getattr(
                    generation,
                    "search_integrity_status",
                    None,
                )
                in {"mismatch", "unavailable"}
            ):
                return False
            return (
                await session.scalar(
                    select(KbChunk.id)
                    .join(
                        KbDocument,
                        (KbDocument.project_id == KbChunk.project_id)
                        & (KbDocument.id == KbChunk.document_id),
                    )
                    .join(Project, Project.id == KbChunk.project_id)
                    .where(
                        KbChunk.project_id == context.project_id,
                        KbChunk.generation_id == generation.id,
                        KbDocument.status == "active",
                        KbDocument.deleted_at.is_(None),
                        Project.status == "active",
                    )
                    .limit(1)
                )
                is not None
            )

    async def search(context: ToolContext, arguments: dict[str, object]) -> dict[str, object]:
        if search_index is None:
            return {"chunks": [], "outcome": "unavailable", "error_code": "search_unavailable"}
        query = arguments["query"]
        top_k = arguments["top_k"]
        if not isinstance(query, str) or not isinstance(top_k, int):
            raise ToolExecutionError("Invalid knowledge search arguments")
        async with session_factory() as session, session.begin():
            settings = await get_active_knowledge_settings(session, project_id=context.project_id)
            if settings is None or settings.active_generation_id is None:
                return {"chunks": []}
            generation = await get_active_knowledge_generation(
                session,
                project_id=context.project_id,
                generation_id=settings.active_generation_id,
            )
            if generation is None or generation.status != "active":
                return {"chunks": []}
            if getattr(generation, "search_integrity_status", None) in {"mismatch", "unavailable"}:
                return {
                    "chunks": [],
                    "outcome": "unavailable",
                    "error_code": "knowledge_index_unhealthy",
                }
            generation_id = generation.id
            model_id = generation.model_id
            model_version = generation.model_version
            dimension = generation.dimension

        call_key = hashlib.sha256(f"{context.session_id}:{context.call_id}".encode()).hexdigest()
        provider = embedding_provider_factory(model_id)
        billed = await run_billed_embedding_call(
            session_factory,
            provider=provider,
            account_id=None,
            project_id=context.project_id,
            operation_id=f"knowledge-search:{call_key}",
            model_id=model_id,
            price_version=None,
            texts=[query],
        )
        if len(billed.response.vectors) != 1:
            raise ToolExecutionError("Search requires one query embedding")
        query_vector = billed.response.vectors[0]
        if len(query_vector) != dimension:
            raise ToolExecutionError("Query embedding dimension differs from active generation")
        ranked_points = await search_index.search_knowledge_documents(
            project_id=context.project_id,
            generation_id=generation_id,
            vector=list(query_vector),
            model_id=model_id,
            model_version=model_version,
            limit=top_k,
        )
        if not ranked_points:
            return {"chunks": []}

        point_ids = [point_id for point_id, _ in ranked_points]
        async with session_factory() as session, session.begin():
            chunks = (
                await session.scalars(
                    select(KbChunk)
                    .join(
                        KbDocument,
                        (
                            (KbDocument.project_id == KbChunk.project_id)
                            & (KbDocument.id == KbChunk.document_id)
                        ),
                    )
                    .join(Project, Project.id == KbChunk.project_id)
                    .join(
                        KnowledgeGeneration,
                        (
                            (KnowledgeGeneration.project_id == KbChunk.project_id)
                            & (KnowledgeGeneration.id == KbChunk.generation_id)
                        ),
                    )
                    .where(
                        KbChunk.project_id == context.project_id,
                        KbChunk.generation_id == generation_id,
                        KbChunk.id.in_(point_ids),
                        KbDocument.status == "active",
                        KbDocument.deleted_at.is_(None),
                        Project.status == "active",
                        KnowledgeGeneration.status == "active",
                    )
                )
            ).all()
        by_id = {chunk.id: chunk for chunk in chunks}
        results: list[dict[str, object]] = []
        for point_id, score in ranked_points:
            chunk = by_id.get(point_id)
            if chunk is None:
                continue
            content = redact_sensitive_data(chunk.content, mask_personal_data=True)
            results.append(
                {
                    "content": content[:1200] if isinstance(content, str) else "",
                    "document_id": chunk.document_id,
                    "chunk_index": chunk.chunk_index,
                    "score": score,
                }
            )
        return {"chunks": results}

    definition = ToolDefinition(
        name="knowledge.search",
        description="Search the active knowledge generation for relevant text chunks.",
        arguments_model=KnowledgeSearchArguments,
        handler=search,
        timeout_seconds=30,
        max_result_bytes=32_768,
        readiness=ready,
    )
    selected_registry.register(definition)
    from ai_seller_core.dialog.catalog_tools import register_catalog_tools

    register_catalog_tools(
        selected_registry,
        session_factory=session_factory,
        embedding_provider_factory=embedding_provider_factory,
        search_index=search_index,
    )
    return RegisteredToolExecutor(
        selected_registry,
        audit_sink=DatabaseToolAuditSink(session_factory),
    )


async def _unconfigured_search(
    _context: ToolContext, _arguments: dict[str, object]
) -> dict[str, object]:
    raise ToolExecutionError("Knowledge search runtime is not configured")


DEFAULT_TOOL_REGISTRY.register(
    ToolDefinition(
        name="knowledge.search",
        description="Search the active knowledge generation for relevant text chunks.",
        arguments_model=KnowledgeSearchArguments,
        handler=_unconfigured_search,
        timeout_seconds=30,
        max_result_bytes=32_768,
    )
)
