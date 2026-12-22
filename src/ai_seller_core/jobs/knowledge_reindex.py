from __future__ import annotations

import math
from collections.abc import Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import delete, func, select, text
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ai_seller_core.dialog.embedding_provider import EmbeddingProvider
from ai_seller_core.dialog.provider_errors import LLMProviderCallError
from ai_seller_core.dialog.provider_service import run_billed_embedding_call
from ai_seller_core.jobs.context import job_execution, require_job_lease
from ai_seller_core.knowledge.chunking import prepare_chunks
from ai_seller_core.knowledge.readers import ExtractionError, extract_document
from ai_seller_core.persistence.billing_models import LlmModel
from ai_seller_core.persistence.catalog_models import (
    KbChunk,
    KbDocument,
    KnowledgeGeneration,
    ProjectKnowledgeSettings,
)
from ai_seller_core.persistence.knowledge_service import (
    get_active_knowledge_settings,
    knowledge_chunk_budget,
    mark_document_failed,
)
from ai_seller_core.persistence.models import AuditLog, Project
from ai_seller_core.persistence.search_index import (
    ProjectSearchIndex,
    SearchIndexCleanupError,
    SearchIndexOperationError,
)
from ai_seller_core.prices.upload_storage import LocalCatalogStorage

_EMBEDDING_BATCH_SIZE = 32


class KnowledgeReindexError(RuntimeError):
    def __init__(self, code: str) -> None:
        super().__init__(code)
        self.code = code


def build_knowledge_reindex_handler(
    *,
    session_factory: async_sessionmaker[AsyncSession],
    embedding_provider_factory: Callable[[str], EmbeddingProvider] | None,
    search_index: ProjectSearchIndex | None,
) -> Callable[[dict[str, Any]], Any]:
    async def handle(payload: dict[str, Any]) -> None:
        project_id = str(payload["project_id"])
        generation_id = str(payload["generation_id"])
        requested_by = str(payload["requested_by"])

        if search_index is None:
            await _fail_generation(
                session_factory,
                project_id=project_id,
                generation_id=generation_id,
                error_code="search_index_unavailable",
                search_index=None,
            )
            return
        if embedding_provider_factory is None:
            await _fail_generation(
                session_factory,
                project_id=project_id,
                generation_id=generation_id,
                error_code="embedding_provider_unavailable",
                search_index=search_index,
            )
            return

        async with session_factory() as session:
            async with session.begin():
                if (
                    await session.scalar(
                        select(Project.status)
                        .where(Project.id == project_id)
                        .with_for_update(key_share=True)
                    )
                    != "active"
                ):
                    return
                generation = await session.scalar(
                    select(KnowledgeGeneration)
                    .where(
                        KnowledgeGeneration.project_id == project_id,
                        KnowledgeGeneration.id == generation_id,
                    )
                    .with_for_update()
                )
                if generation is None or generation.status != "building":
                    return

                settings = await session.scalar(
                    select(ProjectKnowledgeSettings)
                    .where(ProjectKnowledgeSettings.project_id == project_id)
                    .order_by(ProjectKnowledgeSettings.revision.desc())
                    .limit(1)
                )
                if (
                    settings is None
                    or settings.embedding_model_id != generation.model_id
                    or settings.embedding_model_version != generation.model_version
                ):
                    generation.status = "failed"
                    generation.error_code = "project_model_changed"
                    generation.completed_at = datetime.now(UTC)
                    return

                model = await session.scalar(
                    select(LlmModel).where(
                        LlmModel.model_id == generation.model_id,
                        LlmModel.version == generation.model_version,
                        LlmModel.is_active.is_(True),
                    )
                )
                if model is None or model.capabilities.get("embeddings") is not True:
                    generation.status = "failed"
                    generation.error_code = "embedding_model_unavailable"
                    generation.completed_at = datetime.now(UTC)
                    return

                documents = list(
                    (
                        await session.scalars(
                            select(KbDocument)
                            .where(
                                KbDocument.project_id == project_id,
                                KbDocument.status == "active",
                                KbDocument.content.is_not(None),
                            )
                            .order_by(KbDocument.id)
                        )
                    ).all()
                )
                latest = {}
                for document in documents:
                    previous = latest.get(document.source_key)
                    if previous is None or document.version > previous.version:
                        latest[document.source_key] = document
                try:
                    chunks, chunk_meta = [], {}
                    for document in sorted(latest.values(), key=lambda row: row.id):
                        prepared = prepare_chunks(
                            document.content or "",
                            document.source_metadata.get("_extraction_spans", []),
                            max_tokens=knowledge_chunk_budget(model),
                        )
                        for index, item in enumerate(prepared):
                            chunks.append((document.id, index, item["content"]))
                            chunk_meta[(document.id, index)] = item
                except ValueError:
                    generation.status = "failed"
                    generation.error_code = "knowledge_chunk_limit_invalid"
                    generation.completed_at = datetime.now(UTC)
                    return
                if not chunks:
                    generation.status = "failed"
                    generation.error_code = "knowledge_documents_required"
                    generation.completed_at = datetime.now(UTC)
                    return

                generation.total_chunks = len(chunks)
                indexed_chunks = generation.indexed_chunks
                model_id = generation.model_id
                model_version = generation.model_version
                dimension = generation.dimension
                if generation.cancel_requested:
                    should_cancel = True
                else:
                    should_cancel = False

        if should_cancel:
            await _cancel_generation(
                session_factory,
                project_id=project_id,
                generation_id=generation_id,
                search_index=search_index,
            )
            return

        # Actual Meilisearch verifies administrative space registration before any paid call.
        require_space = getattr(search_index, "require_embedding_space", None)
        if require_space is not None:
            try:
                await search_index.check()
                configured_dimension = await require_space(
                    model_id=model_id, model_version=model_version
                )
                if dimension is not None and dimension != configured_dimension:
                    raise SearchIndexOperationError("Embedding space dimension changed")
                dimension = configured_dimension
            except SearchIndexOperationError:
                await _fail_generation(
                    session_factory,
                    project_id=project_id,
                    generation_id=generation_id,
                    error_code="embedding_space_unavailable",
                    search_index=search_index,
                )
                return

        provider = embedding_provider_factory(model_id)
        batches = [
            chunks[index : index + _EMBEDDING_BATCH_SIZE]
            for index in range(indexed_chunks, len(chunks), _EMBEDDING_BATCH_SIZE)
        ]
        for batch_index, batch in enumerate(batches, start=indexed_chunks // _EMBEDDING_BATCH_SIZE):
            work_state = await _reindex_work_state(
                session_factory,
                project_id=project_id,
                generation_id=generation_id,
            )
            if work_state == "cancel":
                await _cancel_generation(
                    session_factory,
                    project_id=project_id,
                    generation_id=generation_id,
                    search_index=search_index,
                )
                return
            if work_state == "model_changed":
                await _fail_generation(
                    session_factory,
                    project_id=project_id,
                    generation_id=generation_id,
                    error_code="project_model_changed",
                    search_index=search_index,
                )
                return
            if work_state != "building":
                return

            operation_id = f"knowledge-reindex:{generation_id}:{batch_index}"
            try:

                async def guard(session):
                    if (
                        await session.scalar(
                            select(Project.status)
                            .where(Project.id == project_id)
                            .with_for_update(key_share=True)
                        )
                        != "active"
                    ):
                        raise KnowledgeReindexError("project_not_active")

                billed = await run_billed_embedding_call(
                    session_factory,
                    provider=provider,
                    account_id=None,
                    project_id=project_id,
                    operation_id=operation_id,
                    model_id=model_id,
                    price_version=None,
                    texts=[content for _, _, content in batch],
                    before_reserve=guard,
                )
                vectors = billed.response.vectors
                batch_dimension = _validate_vectors(vectors, len(batch))
                if dimension is not None and batch_dimension != dimension:
                    raise KnowledgeReindexError("embedding_dimension_changed")
                dimension = batch_dimension

                points: list[dict[str, object]] = []
                new_chunks: list[KbChunk] = []
                for (document_id, chunk_index, content), vector in zip(batch, vectors, strict=True):
                    chunk_id = str(
                        uuid5(
                            NAMESPACE_URL,
                            f"knowledge:{project_id}:{generation_id}:{document_id}:{chunk_index}",
                        )
                    )
                    vector_id = chunk_id
                    points.append(
                        {
                            "id": vector_id,
                            "vector": list(vector),
                            "payload": {
                                "project_id": project_id,
                                "generation_id": generation_id,
                                "document_id": document_id,
                                "chunk_id": chunk_id,
                                "chunk_index": chunk_index,
                                "object_type": "kb_chunk",
                            },
                        }
                    )
                    new_chunks.append(
                        KbChunk(
                            id=chunk_id,
                            project_id=project_id,
                            document_id=document_id,
                            generation_id=generation_id,
                            chunk_index=chunk_index,
                            content=content,
                            content_hash=chunk_meta[(document_id, chunk_index)]["content_hash"],
                            source_metadata=chunk_meta[(document_id, chunk_index)][
                                "source_metadata"
                            ],
                            vector_id=vector_id,
                        )
                    )

                await search_index.upsert_knowledge_documents(
                    project_id=project_id,
                    generation_id=generation_id,
                    documents=points,
                    model_id=model_id,
                    model_version=model_version,
                    session_factory=session_factory,
                    operation_id=operation_id,
                )
                async with session_factory() as session:
                    async with session.begin():
                        if (
                            await session.scalar(
                                select(Project.status)
                                .where(Project.id == project_id)
                                .with_for_update(key_share=True)
                            )
                            != "active"
                        ):
                            return
                        generation = await session.scalar(
                            select(KnowledgeGeneration)
                            .where(
                                KnowledgeGeneration.project_id == project_id,
                                KnowledgeGeneration.id == generation_id,
                            )
                            .with_for_update()
                        )
                        if generation is None or generation.status != "building":
                            return
                        generation.dimension = dimension
                        generation.indexed_chunks += len(new_chunks)
                        session.add_all(new_chunks)
            except (
                LLMProviderCallError,
                KnowledgeReindexError,
                SearchIndexOperationError,
            ) as error:
                await _fail_generation(
                    session_factory,
                    project_id=project_id,
                    generation_id=generation_id,
                    error_code=(
                        error.code
                        if isinstance(error, KnowledgeReindexError)
                        else "embedding_call_failed"
                        if isinstance(error, LLMProviderCallError)
                        else "vector_upsert_failed"
                    ),
                    search_index=search_index,
                )
                return

        await _activate_generation(
            session_factory,
            project_id=project_id,
            generation_id=generation_id,
            requested_by=requested_by,
            search_index=search_index,
        )

    return handle


def _validate_vectors(vectors: tuple[tuple[float, ...], ...], expected: int) -> int:
    if len(vectors) != expected or not vectors:
        raise KnowledgeReindexError("embedding_result_count_mismatch")
    dimension = len(vectors[0])
    if dimension <= 0 or any(
        len(vector) != dimension
        or not any(vector)
        or any(not math.isfinite(value) for value in vector)
        for vector in vectors
    ):
        raise KnowledgeReindexError("embedding_dimension_invalid")
    return dimension


async def _reindex_work_state(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    project_id: str,
    generation_id: str,
) -> str:
    async with session_factory() as session:
        generation = await session.scalar(
            select(KnowledgeGeneration).where(
                KnowledgeGeneration.project_id == project_id,
                KnowledgeGeneration.id == generation_id,
                KnowledgeGeneration.project_id.in_(
                    select(Project.id).where(Project.status == "active")
                ),
            )
        )
        if generation is None:
            return "missing"
        if generation.status != "building":
            return generation.status
        if generation.cancel_requested:
            return "cancel"
        current = await session.scalar(
            select(ProjectKnowledgeSettings)
            .where(ProjectKnowledgeSettings.project_id == project_id)
            .order_by(ProjectKnowledgeSettings.revision.desc())
            .limit(1)
        )
        if (
            current is None
            or current.embedding_model_id != generation.model_id
            or current.embedding_model_version != generation.model_version
        ):
            return "model_changed"
        return "building"


async def _fail_generation(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    project_id: str,
    generation_id: str,
    error_code: str,
    search_index: ProjectSearchIndex | None,
) -> None:
    async with session_factory() as session:
        async with session.begin():
            generation = await session.scalar(
                select(KnowledgeGeneration)
                .where(
                    KnowledgeGeneration.project_id == project_id,
                    KnowledgeGeneration.id == generation_id,
                )
                .with_for_update()
            )
            if generation is None or generation.status != "building":
                return
            await session.execute(
                delete(KbChunk).where(
                    KbChunk.project_id == project_id,
                    KbChunk.generation_id == generation_id,
                )
            )
            generation.status = "failed"
            generation.error_code = error_code
            generation.completed_at = datetime.now(UTC)

    if search_index is not None:
        try:
            await search_index.delete_knowledge_generation(
                project_id=project_id,
                generation_id=generation_id,
            )
        except SearchIndexCleanupError:
            async with session_factory() as session:
                async with session.begin():
                    generation = await session.scalar(
                        select(KnowledgeGeneration)
                        .where(
                            KnowledgeGeneration.project_id == project_id,
                            KnowledgeGeneration.id == generation_id,
                        )
                        .with_for_update()
                    )
                    if generation is not None and generation.status == "failed":
                        generation.error_code = "generation_cleanup_failed"


async def _cancel_generation(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    project_id: str,
    generation_id: str,
    search_index: ProjectSearchIndex | None,
) -> None:
    async with session_factory() as session:
        async with session.begin():
            generation = await session.scalar(
                select(KnowledgeGeneration)
                .where(
                    KnowledgeGeneration.project_id == project_id,
                    KnowledgeGeneration.id == generation_id,
                )
                .with_for_update()
            )
            if generation is None or generation.status != "building":
                return
            await session.execute(
                delete(KbChunk).where(
                    KbChunk.project_id == project_id,
                    KbChunk.generation_id == generation_id,
                )
            )
            generation.status = "cancelled"
            generation.completed_at = datetime.now(UTC)

    if search_index is None:
        return

    try:
        await search_index.delete_knowledge_generation(
            project_id=project_id,
            generation_id=generation_id,
        )
    except SearchIndexCleanupError:
        async with session_factory() as session:
            async with session.begin():
                generation = await session.scalar(
                    select(KnowledgeGeneration)
                    .where(
                        KnowledgeGeneration.project_id == project_id,
                        KnowledgeGeneration.id == generation_id,
                    )
                    .with_for_update()
                )
                if generation is not None and generation.status == "cancelled":
                    generation.error_code = "generation_cleanup_failed"


async def _activate_generation(
    session_factory: async_sessionmaker[AsyncSession],
    *,
    project_id: str,
    generation_id: str,
    requested_by: str,
    search_index: ProjectSearchIndex,
) -> None:
    cleanup = False
    async with session_factory() as session:
        async with session.begin():
            if (
                await session.scalar(
                    select(Project.status).where(Project.id == project_id).with_for_update()
                )
                != "active"
            ):
                return
            generation = await session.scalar(
                select(KnowledgeGeneration)
                .where(
                    KnowledgeGeneration.project_id == project_id,
                    KnowledgeGeneration.id == generation_id,
                )
                .with_for_update()
            )
            current = await session.scalar(
                select(ProjectKnowledgeSettings)
                .where(ProjectKnowledgeSettings.project_id == project_id)
                .order_by(ProjectKnowledgeSettings.revision.desc())
                .limit(1)
                .with_for_update()
            )
            chunk_count = await session.scalar(
                select(func.count(KbChunk.id)).where(
                    KbChunk.project_id == project_id,
                    KbChunk.generation_id == generation_id,
                )
            )
            if generation is None or generation.status != "building":
                return
            if generation.cancel_requested:
                generation.status = "cancelled"
                generation.completed_at = datetime.now(UTC)
                await session.execute(
                    delete(KbChunk).where(
                        KbChunk.project_id == project_id,
                        KbChunk.generation_id == generation_id,
                    )
                )
                cleanup = True
            elif (
                current is None
                or current.embedding_model_id != generation.model_id
                or current.embedding_model_version != generation.model_version
                or generation.dimension is None
                or generation.indexed_chunks != generation.total_chunks
                or generation.indexed_chunks != chunk_count
            ):
                generation.status = "failed"
                generation.error_code = "generation_validation_failed"
                generation.completed_at = datetime.now(UTC)
                await session.execute(
                    delete(KbChunk).where(
                        KbChunk.project_id == project_id,
                        KbChunk.generation_id == generation_id,
                    )
                )
                cleanup = True
            else:
                old_generation = None
                if current.active_generation_id is not None:
                    old_generation = await session.scalar(
                        select(KnowledgeGeneration)
                        .where(
                            KnowledgeGeneration.project_id == project_id,
                            KnowledgeGeneration.id == current.active_generation_id,
                        )
                        .with_for_update()
                    )
                if old_generation is not None:
                    old_generation.status = "retired"
                    await session.flush()

                generation.status = "active"
                generation.completed_at = datetime.now(UTC)
                revision = current.revision + 1
                session.add(
                    ProjectKnowledgeSettings(
                        project_id=project_id,
                        revision=revision,
                        embedding_model_id=current.embedding_model_id,
                        embedding_model_version=current.embedding_model_version,
                        active_generation_id=generation_id,
                        rag_mode=current.rag_mode,
                        search_type=current.search_type,
                        relevance_threshold=current.relevance_threshold,
                        max_chunks=current.max_chunks,
                        max_chunk_chars=current.max_chunk_chars,
                        token_budget=current.token_budget,
                        created_by=requested_by,
                    )
                )
                project = await session.get(Project, project_id)
                if project is not None:
                    session.add(
                        AuditLog(
                            account_id=project.account_id,
                            project_id=project_id,
                            actor_id=requested_by,
                            action="project.knowledge_settings.updated",
                            entity_type="project_knowledge_settings",
                            entity_id=project_id,
                            diff={"revision": str(revision)},
                        )
                    )
    if cleanup:
        try:
            await search_index.delete_knowledge_generation(
                project_id=project_id,
                generation_id=generation_id,
            )
        except SearchIndexCleanupError:
            async with session_factory() as session:
                async with session.begin():
                    generation = await session.scalar(
                        select(KnowledgeGeneration)
                        .where(
                            KnowledgeGeneration.project_id == project_id,
                            KnowledgeGeneration.id == generation_id,
                        )
                        .with_for_update()
                    )
                    if generation is not None:
                        generation.error_code = "generation_cleanup_failed"


def build_knowledge_document_handler(*, session_factory, settings):
    async def handle(payload):
        context = job_execution.get()
        if context is None:
            raise RuntimeError("Document processing requires a job lease")
        project_id, document_id = payload["project_id"], payload["document_id"]
        # A separate transaction holds one of three project slots. It holds no row
        # locks while parsing, and releases the slot on success, error or cancellation.
        async with session_factory() as admission, admission.begin():
            acquired = False
            for slot in range(3):
                acquired = await admission.scalar(
                    text("SELECT pg_try_advisory_xact_lock(hashtextextended(:key,0))"),
                    {"key": f"knowledge-document:{project_id}:{slot}"},
                )
                if acquired:
                    break
            if not acquired:
                async with session_factory() as session, session.begin():
                    job = await require_job_lease(session, project_id=project_id, context=context)
                    job.status = "pending"
                    job.available_at = datetime.now(UTC) + timedelta(seconds=2)
                    job.lease_owner = None
                    job.lease_until = None
                    job.attempts = max(0, job.attempts - 1)
                return
            async with session_factory() as session, session.begin():
                await require_job_lease(session, project_id=project_id, context=context)
                document = await session.scalar(
                    select(KbDocument).where(
                        KbDocument.project_id == project_id,
                        KbDocument.id == document_id,
                        KbDocument.operation_id == context.id,
                    )
                )
                if document is None or document.status != "processing":
                    return
                project_status = await session.scalar(
                    select(Project.status).where(Project.id == project_id)
                )
                current = await get_active_knowledge_settings(session, project_id=project_id)
                model = (
                    await session.scalar(
                        select(LlmModel).where(
                            LlmModel.model_id == current.embedding_model_id,
                            LlmModel.version == current.embedding_model_version,
                        )
                    )
                    if current and current.embedding_model_id
                    else None
                )
                snapshot = {
                    "key": document.storage_key,
                    "checksum": document.checksum_sha256,
                    "format": document.format,
                    "metadata": dict(document.source_metadata),
                }
                try:
                    budget = knowledge_chunk_budget(model)
                    budget_error = None
                except ValueError:
                    budget, budget_error = 4000, "knowledge_document_token_limit_invalid"
            try:
                if project_status != "active":
                    raise ExtractionError("knowledge_document_project_inactive")
                if budget_error:
                    raise ExtractionError(budget_error)
                if not snapshot["key"] or not snapshot["checksum"]:
                    raise ExtractionError("knowledge_document_original_unavailable")
                root = (
                    settings.catalog_upload_storage_root
                    if snapshot["metadata"].get("upload_id")
                    else settings.knowledge_storage_root
                )
                store = LocalCatalogStorage(Path(root))
                result = await extract_document(
                    store.path(snapshot["key"]),
                    snapshot["format"],
                    snapshot["checksum"],
                    max_tokens=budget,
                    memory_bytes=settings.knowledge_parse_memory_bytes,
                )
            except ExtractionError as exc:
                async with session_factory() as session, session.begin():
                    await require_job_lease(session, project_id=project_id, context=context)
                    await mark_document_failed(
                        session,
                        project_id=project_id,
                        document_id=document_id,
                        operation_id=context.id,
                        code=exc.code,
                    )
                return
            async with session_factory() as session, session.begin():
                await require_job_lease(session, project_id=project_id, context=context)
                project = await session.scalar(
                    select(Project).where(Project.id == project_id).with_for_update(key_share=True)
                )
                document = await session.scalar(
                    select(KbDocument)
                    .where(
                        KbDocument.project_id == project_id,
                        KbDocument.id == document_id,
                        KbDocument.operation_id == context.id,
                    )
                    .with_for_update()
                )
                if document is None or document.status != "processing":
                    return
                if project is None or project.status != "active":
                    await mark_document_failed(
                        session,
                        project_id=project_id,
                        document_id=document_id,
                        operation_id=context.id,
                        code="knowledge_document_project_inactive",
                    )
                    return
                await session.execute(
                    delete(KbChunk).where(
                        KbChunk.project_id == project_id,
                        KbChunk.document_id == document_id,
                        KbChunk.generation_id.is_(None),
                    )
                )
                for index, chunk in enumerate(result["chunks"]):
                    chunk_id = str(
                        uuid5(
                            NAMESPACE_URL,
                            f"knowledge-source:{project_id}:{document_id}:{index}:{chunk['content_hash']}",
                        )
                    )
                    session.add(
                        KbChunk(
                            id=chunk_id,
                            project_id=project_id,
                            document_id=document_id,
                            chunk_index=index,
                            content=chunk["content"],
                            content_hash=chunk["content_hash"],
                            source_metadata=chunk["source_metadata"],
                        )
                    )
                document.content = result["content"]
                document.source_metadata = {
                    **snapshot["metadata"],
                    "_extraction_spans": result["spans"],
                    "_chunk_token_limit": budget,
                }
                document.status = "active"
                document.error_code = None

    return handle
