from __future__ import annotations

import hashlib
import json
import math
from collections.abc import Callable

from pydantic import Field
from sqlalchemy import exists, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker
from sqlalchemy.orm import aliased

from ai_seller_core.dialog.embedding_provider import EmbeddingProvider
from ai_seller_core.dialog.provider_service import run_billed_embedding_call
from ai_seller_core.dialog.retrieval import (
    RetrievalBudgetExceeded,
    current_retrieval,
    reuse_retrieval,
)
from ai_seller_core.dialog.tool_executor import (
    DEFAULT_TOOL_REGISTRY,
    DatabaseToolAuditSink,
    RegisteredToolExecutor,
    StrictToolArguments,
    ToolContext,
    ToolDefinition,
    ToolExecutionError,
    ToolRegistry,
    require_project_tool_session,
)
from ai_seller_core.persistence.catalog_models import KbChunk, KbDocument, KnowledgeGeneration
from ai_seller_core.persistence.entitlements_service import EntitlementAccessError, check_access
from ai_seller_core.persistence.knowledge_service import (
    EmbeddingModelUnavailableError,
    get_active_knowledge_generation,
    get_active_knowledge_settings,
    require_embedding_model,
)
from ai_seller_core.persistence.models import Project
from ai_seller_core.persistence.safe_json import redact_sensitive_data
from ai_seller_core.persistence.search_index import ProjectSearchIndex, SearchIndexOperationError


class KnowledgeSearchArguments(StrictToolArguments):
    query: str = Field(min_length=1, max_length=4000)
    top_k: int = Field(default=5, ge=1, le=5)
    document_id: str | None = Field(
        default=None,
        pattern=r"^[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}$",
    )


def _visible_chunks(project_id, generation_id, document_id=None):
    newer = aliased(KbDocument)
    statement = (
        select(KbChunk, KbDocument)
        .select_from(KbChunk)
        .join(
            KbDocument,
            (KbDocument.project_id == KbChunk.project_id) & (KbDocument.id == KbChunk.document_id),
        )
        .join(Project, Project.id == KbChunk.project_id)
        .join(
            KnowledgeGeneration,
            (KnowledgeGeneration.project_id == KbChunk.project_id)
            & (KnowledgeGeneration.id == KbChunk.generation_id),
        )
        .where(
            KbChunk.project_id == project_id,
            KbChunk.generation_id == generation_id,
            KbDocument.status == "active",
            KbDocument.deleted_at.is_(None),
            Project.status == "active",
            KnowledgeGeneration.status == "active",
            ~exists(
                select(newer.id).where(
                    newer.project_id == KbDocument.project_id,
                    newer.source_key == KbDocument.source_key,
                    newer.version > KbDocument.version,
                    newer.deleted_at.is_(None),
                )
            ),
        )
    )
    if document_id is not None:
        statement = statement.where(KbDocument.id == document_id)
    return statement


def _source(chunk, document, generation_id):
    def safe_label(value, limit):
        value = redact_sensitive_data(value, mask_personal_data=True)
        return value[:limit] if isinstance(value, str) else ""

    metadata = chunk.source_metadata if isinstance(chunk.source_metadata, dict) else {}
    filename = document.filename if isinstance(document.filename, str) else ""
    filename = filename.replace("\\", "/").rsplit("/", 1)[-1]
    source = {
        "reference_id": f"kb:{generation_id}:{chunk.id}",
        "filename": safe_label(filename, 255),
        "title": safe_label(document.title, 160),
        "format": document.format if document.format in {"pdf", "docx", "txt"} else None,
    }
    for key in ("text_start", "text_end"):
        value = metadata.get(key)
        if type(value) is int and value >= 0:
            source[key] = value
    locations = []
    spans = metadata.get("spans", [])
    for span in (spans if isinstance(spans, list) else [])[:8]:
        if not isinstance(span, dict):
            continue
        location = {}
        for key in (
            "page",
            "paragraph",
            "block",
            "span_start",
            "span_end",
            "char_start",
            "char_end",
        ):
            value = span.get(key)
            if type(value) is int and value >= 0:
                location[key] = value
        if isinstance(span.get("section"), str):
            location["section"] = safe_label(span["section"], 120)
        if location:
            locations.append(location)
    if locations:
        source["locations"] = locations
    return source


def _context_size(result):
    # UTF-8 bytes conservatively bound byte-level tokenization; reserve framing too.
    return len(json.dumps(result, ensure_ascii=False, separators=(",", ":")).encode()) + 32


def _bounded_result(ranked, rows, settings, generation_id, top_k, *, legacy=False):
    by_id = {chunk.id: (chunk, document) for chunk, document in rows}
    result = {"outcome": "no_relevant_data", "generation_id": generation_id, "chunks": []}
    seen = set()
    budget_limited = False
    for chunk_id, score in ranked:
        pair = by_id.get(chunk_id)
        if pair is None:
            continue
        chunk, document = pair
        content = redact_sensitive_data(chunk.content, mask_personal_data=True)
        if not isinstance(content, str) or not content.strip():
            continue
        # Legacy projections may predate engine fingerprints. Preserve exact deduplication.
        fingerprint = hashlib.sha256(content.encode()).hexdigest()
        if legacy and fingerprint in seen:
            continue
        candidate = {
            "content": content[: settings.max_chunk_chars],
            "document_id": document.id,
            "version": document.version,
            "chunk_id": chunk.id,
            "chunk_index": chunk.chunk_index,
            "score": score,
            "source": _source(chunk, document, generation_id),
        }
        result["outcome"] = "found"
        low, high = 0, len(candidate["content"])
        original = candidate["content"]
        while low < high:
            middle = (low + high + 1) // 2
            candidate["content"] = original[:middle]
            probe = {**result, "chunks": result["chunks"] + [candidate]}
            if _context_size(probe) <= settings.token_budget:
                low = middle
            else:
                high = middle - 1
        candidate["content"] = original[:low]
        if not candidate["content"].strip():
            budget_limited = True
            continue
        result["chunks"].append(candidate)
        seen.add(fingerprint)
        if len(result["chunks"]) >= min(top_k, settings.max_chunks):
            break
    result["outcome"] = "found" if result["chunks"] else "no_relevant_data"
    if not result["chunks"] and budget_limited:
        result.update(outcome="unavailable", error_code="knowledge_context_budget_exhausted")
    return result


def build_knowledge_search_executor(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    embedding_provider_factory: Callable[[str], EmbeddingProvider],
    search_index: ProjectSearchIndex | None,
    registry: ToolRegistry | None = None,
    hybrid_semantic_ratio: float = 0.5,
) -> RegisteredToolExecutor:
    if not math.isfinite(hybrid_semantic_ratio) or not 0 < hybrid_semantic_ratio < 1:
        raise ValueError("Knowledge hybrid ratio must be between zero and one")
    selected_registry = registry or ToolRegistry()

    async def authorize(session, context):
        project = await require_project_tool_session(session, context)
        await check_access(
            session,
            account_id=project.account_id,
            project_id=context.project_id,
            action="knowledge_base",
        )
        return project

    async def ready(context: ToolContext) -> bool:
        if search_index is None:
            return False
        async with session_factory() as session, session.begin():
            try:
                await authorize(session, context)
            except (ToolExecutionError, EntitlementAccessError):
                return False
            settings = await get_active_knowledge_settings(session, project_id=context.project_id)
            if settings is None or settings.active_generation_id is None:
                return False
            generation = await get_active_knowledge_generation(
                session,
                project_id=context.project_id,
                generation_id=settings.active_generation_id,
            )
            if generation is None or generation.status != "active":
                return False
            if generation.search_integrity_status in {"mismatch", "unavailable"}:
                return False
            if (
                settings.search_type != "vector"
                and (generation.manifest or {}).get("search_projection_version") != 1
            ):
                return False
            return (
                await session.scalar(
                    _visible_chunks(context.project_id, generation.id)
                    .with_only_columns(KbChunk.id)
                    .limit(1)
                )
                is not None
            )

    def empty(outcome, code=None):
        result = {"chunks": [], "outcome": outcome}
        if code:
            result["error_code"] = code
        return result

    async def search(context: ToolContext, arguments: dict[str, object]) -> dict[str, object]:
        query = redact_sensitive_data(arguments["query"], mask_personal_data=True).strip()
        top_k, document_id = arguments["top_k"], arguments.get("document_id")
        if not query:
            raise ToolExecutionError("Knowledge search query must not be blank")
        async with session_factory() as session, session.begin():
            try:
                project = await authorize(session, context)
            except (ToolExecutionError, EntitlementAccessError):
                return empty("unavailable", "knowledge_access_denied")
            settings = await get_active_knowledge_settings(session, project_id=context.project_id)
            if settings is None or settings.active_generation_id is None:
                return empty("not_ready", "knowledge_generation_not_ready")
            generation = await get_active_knowledge_generation(
                session,
                project_id=context.project_id,
                generation_id=settings.active_generation_id,
            )
            if generation is None or generation.status != "active":
                return empty("not_ready", "knowledge_generation_not_ready")
            if generation.search_integrity_status in {"mismatch", "unavailable"}:
                return empty("unavailable", "knowledge_index_unhealthy")
            if search_index is None:
                return empty("unavailable", "search_unavailable")
            modern = (generation.manifest or {}).get("search_projection_version") == 1
            if not modern and settings.search_type != "vector":
                return empty("not_ready", "knowledge_projection_not_ready")
            generation_id, revision = generation.id, settings.revision
            model_id, model_version, dimension = (
                generation.model_id,
                generation.model_version,
                generation.dimension,
            )
            allowed = list(
                await session.scalars(
                    _visible_chunks(context.project_id, generation_id, document_id)
                    .with_only_columns(KbDocument.id)
                    .distinct()
                )
            )
            if not allowed:
                return empty("no_relevant_data")
            account_id = project.account_id
            search_type, threshold = settings.search_type, settings.relevance_threshold
            if search_type != "keyword":
                try:
                    model = await require_embedding_model(session, model_id, model_version)
                except EmbeddingModelUnavailableError:
                    return empty("unavailable", "knowledge_embedding_unavailable")
                window = model.capabilities.get("context_window_tokens")
                if type(window) is not int or window <= 0:
                    return empty("unavailable", "knowledge_embedding_unavailable")
                if len(query.encode()) + 32 > window:
                    return empty("unavailable", "knowledge_query_too_large")
            limit = min(top_k, settings.max_chunks)
        retrieval = current_retrieval()

        async def guard(session):
            await authorize(session, context)
            current = await get_active_knowledge_settings(session, project_id=context.project_id)
            fresh = await get_active_knowledge_generation(
                session, project_id=context.project_id, generation_id=generation_id
            )
            if (
                current is None
                or current.revision != revision
                or current.active_generation_id != generation_id
                or fresh is None
                or fresh.status != "active"
                or fresh.search_integrity_status in {"mismatch", "unavailable"}
                or await session.scalar(
                    _visible_chunks(context.project_id, generation_id, document_id)
                    .with_only_columns(KbChunk.id)
                    .limit(1)
                )
                is None
            ):
                raise ToolExecutionError("Knowledge snapshot changed before reservation")

        cache_key = [
            "knowledge",
            context.project_id,
            context.session_id,
            generation_id,
            revision,
            " ".join(query.split()).casefold(),
            document_id,
            limit,
        ]

        async def retrieve_ranked():
            vector = None
            if search_type != "keyword":
                call_key = hashlib.sha256(
                    f"{context.project_id}:{context.session_id}:{context.call_id}".encode()
                ).hexdigest()
                if retrieval is not None:
                    call_key = retrieval.operation_id(
                        "knowledge", f"{context.project_id}:{context.session_id}"
                    )
                try:
                    provider = embedding_provider_factory(model_id)
                    billed = await run_billed_embedding_call(
                        session_factory,
                        provider=provider,
                        account_id=account_id,
                        project_id=context.project_id,
                        operation_id=f"knowledge-search:{call_key}",
                        model_id=model_id,
                        price_version=model_version,
                        texts=[query],
                        before_reserve=guard,
                        budget_guard=(
                            current_retrieval().budget_guard_for("knowledge")
                            if current_retrieval()
                            else None
                        ),
                    )
                    if current_retrieval() is not None:
                        current_retrieval().actual_cost += billed.usage_record.dancoin_cost
                    vectors = billed.response.vectors
                    if len(vectors) != 1 or len(vectors[0]) != dimension:
                        return empty("unavailable", "knowledge_embedding_invalid")
                    vector = list(vectors[0])
                except RetrievalBudgetExceeded as exc:
                    return empty("unavailable", exc.code)
                except Exception:
                    return empty("unavailable", "knowledge_embedding_unavailable")
            try:
                ranked = await search_index.search_knowledge_documents(
                    project_id=context.project_id,
                    generation_id=generation_id,
                    vector=vector,
                    model_id=model_id,
                    model_version=model_version,
                    query=query,
                    search_type=search_type,
                    relevance_threshold=threshold,
                    semantic_ratio=hybrid_semantic_ratio,
                    limit=limit,
                    document_ids=allowed if modern else None,
                    deduplicate=modern,
                )
            except (SearchIndexOperationError, ValueError):
                return empty("unavailable", "search_unavailable")
            return ranked

        try:
            ranked = await reuse_retrieval(cache_key, retrieve_ranked, source="knowledge")
        except RetrievalBudgetExceeded as exc:
            return empty("unavailable", exc.code)
        if isinstance(ranked, dict):
            return ranked
        async with session_factory() as session, session.begin():
            try:
                await authorize(session, context)
            except (ToolExecutionError, EntitlementAccessError):
                return empty("unavailable", "knowledge_access_denied")
            current = await get_active_knowledge_settings(session, project_id=context.project_id)
            if current is None or current.active_generation_id != generation_id:
                return empty("not_ready", "knowledge_generation_changed")
            if current.revision != revision:
                return empty("not_ready", "knowledge_settings_changed")
            fresh = await get_active_knowledge_generation(
                session,
                project_id=context.project_id,
                generation_id=generation_id,
            )
            if fresh is None or fresh.status != "active":
                return empty("not_ready", "knowledge_generation_changed")
            if fresh.search_integrity_status in {"mismatch", "unavailable"}:
                return empty("unavailable", "knowledge_index_unhealthy")
            rows = (
                await session.execute(
                    _visible_chunks(context.project_id, generation_id, document_id).where(
                        KbChunk.id.in_([chunk_id for chunk_id, _ in ranked])
                    )
                )
            ).all()
        return _bounded_result(ranked, rows, current, generation_id, limit, legacy=not modern)

    async def unavailable(context, arguments):
        # Unready tools stay out of LLM schemas; explicit calls retain domain diagnostics.
        async with session_factory() as session, session.begin():
            try:
                await authorize(session, context)
            except (ToolExecutionError, EntitlementAccessError):
                return {"outcome": "unavailable", "error_code": "tool_not_ready"}
        return await search(context, arguments)

    async def validate_reference(context, reference):
        async with session_factory() as session, session.begin():
            await authorize(session, context)
            current = await get_active_knowledge_settings(session, project_id=context.project_id)
            if current is None or current.active_generation_id != reference["generation_id"]:
                return {}
            generation = await get_active_knowledge_generation(
                session, project_id=context.project_id, generation_id=reference["generation_id"]
            )
            if (
                generation is None
                or generation.status != "active"
                or (generation.search_integrity_status in {"mismatch", "unavailable"})
            ):
                return {}
            pair = (
                await session.execute(
                    _visible_chunks(
                        context.project_id, reference["generation_id"], reference["document_id"]
                    ).where(
                        KbChunk.id == reference["chunk_id"],
                        KbDocument.version == reference["version"],
                    )
                )
            ).first()
            if pair is None:
                return {}
            chunk, document = pair
            return {
                **_source(chunk, document, reference["generation_id"]),
                "kind": "knowledge",
                "document_id": document.id,
                "version": document.version,
            }

    selected_registry.register(
        ToolDefinition(
            name="knowledge.search",
            description="Search project knowledge with bounded text and source references.",
            arguments_model=KnowledgeSearchArguments,
            handler=search,
            timeout_seconds=30,
            max_result_bytes=32_768,
            readiness=ready,
            on_unavailable=unavailable,
            validate_reference=validate_reference,
        )
    )
    from ai_seller_core.dialog.catalog_tools import register_catalog_tools

    register_catalog_tools(
        selected_registry,
        session_factory=session_factory,
        embedding_provider_factory=embedding_provider_factory,
        search_index=search_index,
    )

    async def load_rag_mode(project_id: str, session_id: str) -> str:
        async with session_factory() as session, session.begin():
            try:
                await require_project_tool_session(
                    session, ToolContext(project_id=project_id, session_id=session_id)
                )
            except ToolExecutionError:
                return "auto"
            current = await get_active_knowledge_settings(session, project_id=project_id)
            return current.rag_mode if current is not None else "auto"

    executor = RegisteredToolExecutor(
        selected_registry, audit_sink=DatabaseToolAuditSink(session_factory)
    )
    executor.rag_mode_loader = load_rag_mode
    return executor


async def _unconfigured_search(
    _context: ToolContext, _arguments: dict[str, object]
) -> dict[str, object]:
    return {"chunks": [], "outcome": "unavailable", "error_code": "search_unavailable"}


DEFAULT_TOOL_REGISTRY.register(
    ToolDefinition(
        name="knowledge.search",
        description="Search project knowledge with bounded text and source references.",
        arguments_model=KnowledgeSearchArguments,
        handler=_unconfigured_search,
        timeout_seconds=30,
        max_result_bytes=32_768,
    )
)
