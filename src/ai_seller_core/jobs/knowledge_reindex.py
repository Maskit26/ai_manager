from __future__ import annotations

import hashlib
import json
import math
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import NAMESPACE_URL, uuid5

from sqlalchemy import delete, func, select, text
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ai_seller_core.dialog.provider_errors import LLMProviderAmbiguousError, LLMProviderCallError
from ai_seller_core.dialog.provider_service import run_billed_embedding_call
from ai_seller_core.jobs.context import job_execution, require_job_lease
from ai_seller_core.knowledge.readers import ExtractionError, extract_document
from ai_seller_core.persistence.billing_models import LlmModel
from ai_seller_core.persistence.billing_service import ReservationAlreadyClaimedError
from ai_seller_core.persistence.catalog_models import (
    KbChunk,
    KbDocument,
    KnowledgeDocumentDeletion,
    KnowledgeEmbeddingCache,
    KnowledgeGeneration,
    ProjectKnowledgeSettings,
)
from ai_seller_core.persistence.knowledge_service import (
    defer_knowledge_job,
    document_deletion_plan,
    finalize_document_deletion,
    get_active_knowledge_settings,
    knowledge_chunk_budget,
    knowledge_prepared_chunks,
    knowledge_snapshot_documents,
    knowledge_source_revision,
    mark_document_failed,
    persist_knowledge_vector,
)
from ai_seller_core.persistence.llm_handoff_service import LLMOperationAlreadyCompletedError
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


def _knowledge_digest(value):
    return hashlib.sha256(
        json.dumps(
            value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
        ).encode()
    ).hexdigest()


def _knowledge_cache_key(generation, content_hash):
    return _knowledge_digest(
        [generation.model_id, generation.model_version, generation.dimension, 1, content_hash]
    )


async def _locked_knowledge_generation(session, project_id, generation_id):
    from ai_seller_core.persistence.entitlements_service import check_access

    project = await session.scalar(
        select(Project).where(Project.id == project_id).with_for_update()
    )
    if project is None or project.status != "active":
        raise KnowledgeReindexError("project_not_active")
    context = job_execution.get()
    if context is None:
        raise RuntimeError("Knowledge reindex requires a trusted job lease")
    job = await require_job_lease(session, project_id=project_id, context=context)
    if job.kind != "reindex_knowledge" or job.payload.get("generation_id") != generation_id:
        raise RuntimeError("Knowledge generation does not belong to this job")
    generation = await session.scalar(
        select(KnowledgeGeneration)
        .where(
            KnowledgeGeneration.project_id == project_id,
            KnowledgeGeneration.id == generation_id,
        )
        .with_for_update()
    )
    if generation is None or generation.status != "building":
        raise KnowledgeReindexError("knowledge_generation_not_building")
    if generation.cancel_requested:
        raise KnowledgeReindexError("knowledge_generation_cancelled")
    current = await get_active_knowledge_settings(session, project_id=project_id)
    if (
        current is None
        or current.embedding_model_id != generation.model_id
        or current.embedding_model_version != generation.model_version
    ):
        raise KnowledgeReindexError("project_model_changed")
    if generation.maximum_cost is None or not generation.manifest:
        raise KnowledgeReindexError("knowledge_budget_confirmation_required")
    if (
        await knowledge_source_revision(session, project_id)
        != generation.manifest["approved_source_revision"]
    ):
        raise KnowledgeReindexError("knowledge_source_changed")
    if await session.scalar(
        select(KnowledgeDocumentDeletion.id)
        .where(
            KnowledgeDocumentDeletion.project_id == project_id,
            KnowledgeDocumentDeletion.status == "pending",
        )
        .limit(1)
    ):
        raise KnowledgeReindexError("knowledge_document_cleanup_pending")
    await check_access(
        session, account_id=project.account_id, project_id=project_id, action="knowledge_base"
    )
    return generation


async def _freeze_knowledge_snapshot(session, generation, model):
    if "chunk_ids" in generation.manifest:
        return
    if generation.indexed_chunks:
        raise KnowledgeReindexError("knowledge_snapshot_required")
    documents = await knowledge_snapshot_documents(session, generation.project_id)
    chunk_ids, sources, missing = [], [], {}
    for document in documents:
        document_chunks = []
        prepared = await knowledge_prepared_chunks(session, document, model)
        sources.append(
            {
                "document_id": document.id,
                "checksum": document.checksum_sha256,
                "version": document.version,
                "content_hash": _knowledge_digest(document.content),
            }
        )
        for index, item in enumerate(prepared):
            chunk_id = str(
                uuid5(
                    NAMESPACE_URL,
                    f"knowledge:{generation.project_id}:{generation.id}:{document.id}:{index}",
                )
            )
            chunk = KbChunk(
                id=chunk_id,
                project_id=generation.project_id,
                document_id=document.id,
                generation_id=generation.id,
                chunk_index=index,
                content=item["content"],
                content_hash=item["content_hash"],
                source_metadata=item["source_metadata"],
                vector_id=chunk_id,
            )
            document_chunks.append(chunk)
            chunk_ids.append(chunk.id)
            missing.setdefault(
                _knowledge_cache_key(generation, chunk.content_hash),
                {"id": chunk.id, "content_hash": chunk.content_hash},
            )
        session.add_all(document_chunks)
        await session.flush()
        for chunk in document_chunks:
            session.expunge(chunk)
    if not chunk_ids:
        raise KnowledgeReindexError("knowledge_documents_required")
    cache = (
        await session.execute(
            select(KnowledgeEmbeddingCache.cache_key, KnowledgeEmbeddingCache.status).where(
                KnowledgeEmbeddingCache.project_id == generation.project_id,
                KnowledgeEmbeddingCache.cache_key.in_(missing),
            )
        )
    ).all()
    for row in cache:
        if row.status == "ready":
            missing.pop(row.cache_key, None)
        elif row.status == "calling":
            raise KnowledgeReindexError("embedding_outcome_unknown")
        elif row.status == "invalid":
            raise KnowledgeReindexError("embedding_result_invalid")
    for key, chunk in missing.items():
        await session.execute(
            insert(KnowledgeEmbeddingCache)
            .values(
                id=str(uuid5(NAMESPACE_URL, f"knowledge-cache:{generation.project_id}:{key}")),
                project_id=generation.project_id,
                cache_key=key,
                content_hash=chunk["content_hash"],
                model_id=generation.model_id,
                model_version=generation.model_version,
                dimension=generation.dimension,
                text_preparation_version=1,
                status="pending",
                operation_id="",
                vector=None,
            )
            .on_conflict_do_nothing(index_elements=["project_id", "cache_key"])
        )
    keys = list(missing)
    generation.manifest = {
        **generation.manifest,
        "search_projection_version": 1,
        "sources": sources,
        "chunk_ids": chunk_ids,
        "embedding_batches": [
            {
                "operation_id": f"knowledge-reindex:{generation.id}:embedding:{i // 32}",
                "keys": keys[i : i + 32],
                "chunk_ids": [missing[key]["id"] for key in keys[i : i + 32]],
            }
            for i in range(0, len(keys), 32)
        ],
        "index_batches": [chunk_ids[i : i + 32] for i in range(0, len(chunk_ids), 32)],
    }
    generation.total_chunks = len(chunk_ids)
    await session.flush()


async def _knowledge_cache(session, project_id, keys):
    rows = (
        await session.scalars(
            select(KnowledgeEmbeddingCache).where(
                KnowledgeEmbeddingCache.project_id == project_id,
                KnowledgeEmbeddingCache.cache_key.in_(keys),
            )
        )
    ).all()
    return {
        row.cache_key: {
            "status": row.status,
            "vector": row.vector,
            "operation_id": row.operation_id,
        }
        for row in rows
    }


def build_knowledge_reindex_handler(*, session_factory, embedding_provider_factory, search_index):
    async def handle(payload):
        project_id, generation_id = str(payload["project_id"]), str(payload["generation_id"])
        requested_by = str(payload["requested_by"])
        try:
            if search_index is None:
                raise KnowledgeReindexError("search_index_unavailable")
            async with session_factory() as session, session.begin():
                generation = await _locked_knowledge_generation(session, project_id, generation_id)
                model_id, model_version = generation.model_id, generation.model_version
            await search_index.check()
            dimension = await search_index.require_embedding_space(
                model_id=model_id, model_version=model_version
            )
            async with session_factory() as session, session.begin():
                generation = await _locked_knowledge_generation(session, project_id, generation_id)
                if generation.dimension is not None and generation.dimension != dimension:
                    raise KnowledgeReindexError("embedding_dimension_changed")
                generation.dimension = dimension
                model = await session.scalar(
                    select(LlmModel).where(
                        LlmModel.model_id == model_id,
                        LlmModel.version == model_version,
                    )
                )
                if model is None or model.capabilities.get("embeddings") is not True:
                    raise KnowledgeReindexError("embedding_model_unavailable")
                await _freeze_knowledge_snapshot(session, generation, model)
                manifest = generation.manifest
                rows = (
                    await session.execute(
                        select(
                            KbChunk.id,
                            KbChunk.document_id,
                            KbChunk.chunk_index,
                            KbChunk.content,
                            KbChunk.content_hash,
                        ).where(
                            KbChunk.project_id == project_id,
                            KbChunk.generation_id == generation_id,
                        )
                    )
                ).all()
                chunks = {
                    row.id: {
                        "id": row.id,
                        "document_id": row.document_id,
                        "chunk_index": row.chunk_index,
                        "content": row.content,
                        "content_hash": row.content_hash,
                        "key": _knowledge_cache_key(generation, row.content_hash),
                    }
                    for row in rows
                }
                if set(chunks) != set(manifest["chunk_ids"]):
                    raise KnowledgeReindexError("knowledge_snapshot_changed")
                for chunk in chunks.values():
                    if (
                        hashlib.sha256(chunk["content"].encode()).hexdigest()
                        != chunk["content_hash"]
                    ):
                        raise KnowledgeReindexError("knowledge_snapshot_changed")
            provider = None
            for batch in manifest["embedding_batches"]:
                keys, operation_id = batch["keys"], batch["operation_id"]
                async with session_factory() as session:
                    cache = await _knowledge_cache(session, project_id, keys)
                if len(cache) == len(keys) and all(cache[key]["status"] == "ready" for key in keys):
                    continue
                if any(row["status"] == "invalid" for row in cache.values()):
                    raise KnowledgeReindexError("embedding_result_invalid")
                if provider is None:
                    if embedding_provider_factory is None:
                        raise KnowledgeReindexError("embedding_provider_unavailable")
                    provider = embedding_provider_factory(model_id)

                async def guard(session, keys=tuple(keys), operation_id=operation_id):
                    await _locked_knowledge_generation(session, project_id, generation_id)
                    for key in sorted(keys):
                        row = await session.scalar(
                            select(KnowledgeEmbeddingCache)
                            .where(
                                KnowledgeEmbeddingCache.project_id == project_id,
                                KnowledgeEmbeddingCache.cache_key == key,
                            )
                            .with_for_update()
                        )
                        if row is None or row.status not in {"pending", "calling"}:
                            raise KnowledgeReindexError("embedding_batch_changed")
                        if row.status == "calling" and row.operation_id != operation_id:
                            raise KnowledgeReindexError("embedding_outcome_unknown")
                        row.status, row.operation_id = "calling", operation_id

                async def budget_guard(session, maximum_cost, operation_id=operation_id):
                    generation = await session.scalar(
                        select(KnowledgeGeneration)
                        .where(
                            KnowledgeGeneration.project_id == project_id,
                            KnowledgeGeneration.id == generation_id,
                        )
                        .with_for_update()
                    )
                    reservations = dict(generation.cost_reservations)
                    if operation_id not in reservations:
                        if (
                            sum((Decimal(v) for v in reservations.values()), Decimal(0))
                            + maximum_cost
                            > generation.maximum_cost
                        ):
                            raise KnowledgeReindexError("knowledge_budget_exceeded")
                        reservations[operation_id] = str(maximum_cost)
                        generation.cost_reservations = reservations

                async def persist(
                    session,
                    response,
                    keys=tuple(keys),
                    operation_id=operation_id,
                    source_ids=tuple(chunks[cid]["document_id"] for cid in batch["chunk_ids"]),
                ):
                    vectors = response.vectors
                    try:
                        valid = _validate_vectors(vectors, len(keys)) == dimension
                    except KnowledgeReindexError:
                        valid = False
                    for index, key in sorted(enumerate(keys), key=lambda pair: pair[1]):
                        await persist_knowledge_vector(
                            session,
                            project_id=project_id,
                            cache_key=key,
                            operation_id=operation_id,
                            source_document_id=source_ids[index],
                            vector=vectors[index] if valid else (),
                            valid=valid,
                        )

                frozen_texts = [chunks[chunk_id]["content"] for chunk_id in batch["chunk_ids"]]

                class SnapshotProvider:
                    def __init__(self, delegate, expected):
                        self.delegate = delegate
                        self.model_id = delegate.model_id
                        self.expected = tuple(expected)

                    async def embed(self, *, texts):
                        if tuple(texts) != self.expected:
                            raise LLMProviderCallError("Knowledge snapshot redaction changed")
                        return await self.delegate.embed(texts=texts)

                await run_billed_embedding_call(
                    session_factory,
                    provider=SnapshotProvider(provider, frozen_texts),
                    account_id=None,
                    project_id=project_id,
                    operation_id=operation_id,
                    model_id=model_id,
                    price_version=None,
                    texts=frozen_texts,
                    before_reserve=guard,
                    budget_guard=budget_guard,
                    persist_response=persist,
                )
            expected_checksum, offset = 0, 0
            for index, ids in enumerate(manifest["index_batches"]):
                async with session_factory() as session, session.begin():
                    generation = await _locked_knowledge_generation(
                        session, project_id, generation_id
                    )
                    progress = generation.indexed_chunks
                    cache = await _knowledge_cache(
                        session, project_id, [chunks[c]["key"] for c in ids]
                    )
                points = []
                for chunk_id in ids:
                    chunk = chunks[chunk_id]
                    result = cache.get(chunk["key"])
                    if result is None or result["status"] != "ready":
                        raise KnowledgeReindexError("embedding_result_unavailable")
                    vector = result["vector"]
                    if _validate_vectors((tuple(vector),), 1) != dimension:
                        raise KnowledgeReindexError("embedding_dimension_changed")
                    projection_hash = _knowledge_digest(
                        [
                            chunk_id,
                            chunk["document_id"],
                            chunk["chunk_index"],
                            chunk["content_hash"],
                            model_id,
                            model_version,
                            dimension,
                            vector,
                        ]
                    )
                    expected_checksum ^= int(_knowledge_digest([chunk_id, projection_hash]), 16)
                    points.append(
                        {
                            "id": chunk_id,
                            "vector": vector,
                            "payload": {
                                "project_id": project_id,
                                "generation_id": generation_id,
                                "document_id": chunk["document_id"],
                                "chunk_id": chunk_id,
                                "chunk_index": chunk["chunk_index"],
                                "object_type": "kb_chunk",
                                "projection_hash": projection_hash,
                            },
                        }
                    )
                    if manifest.get("search_projection_version") == 1:
                        points[-1]["payload"].update(
                            content=chunk["content"],
                            document_version=next(
                                source["version"]
                                for source in manifest["sources"]
                                if source["document_id"] == chunk["document_id"]
                            ),
                        )
                offset += len(ids)
                if progress >= offset:
                    continue
                await search_index.upsert_knowledge_documents(
                    project_id=project_id,
                    generation_id=generation_id,
                    model_id=model_id,
                    model_version=model_version,
                    documents=points,
                    session_factory=session_factory,
                    operation_id=f"knowledge-reindex:{generation_id}:index:{index}",
                )
                async with session_factory() as session, session.begin():
                    generation = await _locked_knowledge_generation(
                        session, project_id, generation_id
                    )
                    generation.indexed_chunks = offset
            actual = await search_index.knowledge_fingerprint(
                project_id=project_id, generation_id=generation_id
            )
            if actual != (len(chunks), expected_checksum):
                raise KnowledgeReindexError("index_completeness_mismatch")
            await _activate_generation(
                session_factory,
                project_id=project_id,
                generation_id=generation_id,
                requested_by=requested_by,
                search_index=search_index,
            )
        except KnowledgeReindexError as error:
            if error.code == "knowledge_document_cleanup_pending":
                await defer_knowledge_job(session_factory, project_id)
                return
            if error.code == "knowledge_generation_not_building":
                return
            if error.code == "knowledge_generation_cancelled":
                await _cancel_generation(
                    session_factory,
                    project_id=project_id,
                    generation_id=generation_id,
                    search_index=search_index,
                )
            else:
                await _fail_generation(
                    session_factory,
                    project_id=project_id,
                    generation_id=generation_id,
                    error_code=error.code,
                    search_index=search_index,
                )
        except (
            LLMProviderAmbiguousError,
            ReservationAlreadyClaimedError,
            LLMOperationAlreadyCompletedError,
        ):
            await _fail_generation(
                session_factory,
                project_id=project_id,
                generation_id=generation_id,
                error_code="embedding_outcome_unknown",
                search_index=search_index,
            )
        except LLMProviderCallError:
            # The handoff releases the reservation only for a definite provider failure.
            # A different confirmed operation may then reuse these still-unpaid inputs.
            async with session_factory() as session, session.begin():
                rows = (
                    await session.scalars(
                        select(KnowledgeEmbeddingCache)
                        .where(
                            KnowledgeEmbeddingCache.project_id == project_id,
                            KnowledgeEmbeddingCache.operation_id.startswith(
                                f"knowledge-reindex:{generation_id}:embedding:"
                            ),
                            KnowledgeEmbeddingCache.status == "calling",
                        )
                        .with_for_update()
                    )
                ).all()
                for row in rows:
                    row.status, row.operation_id = "pending", ""
            await _fail_generation(
                session_factory,
                project_id=project_id,
                generation_id=generation_id,
                error_code="embedding_call_failed",
                search_index=search_index,
            )

    return handle


def _validate_vectors(vectors: tuple[tuple[float, ...], ...], expected: int) -> int:
    if len(vectors) != expected or not vectors:
        raise KnowledgeReindexError("embedding_result_count_mismatch")
    dimension = len(vectors[0])
    if dimension <= 0 or any(
        len(vector) != dimension
        or any(isinstance(value, bool) for value in vector)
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
            context = job_execution.get()
            if context is not None:
                await require_job_lease(session, project_id=project_id, context=context)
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
            context = job_execution.get()
            if context is not None:
                await require_job_lease(session, project_id=project_id, context=context)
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
            context = job_execution.get()
            if context is not None:
                await require_job_lease(session, project_id=project_id, context=context)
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
                or not generation.manifest
                or await knowledge_source_revision(session, project_id)
                != generation.manifest["approved_source_revision"]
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
                if (
                    document is None
                    or document.status != "processing"
                    or document.deleted_at is not None
                ):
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
                store = LocalCatalogStorage(Path(settings.catalog_upload_storage_root))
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
                if (
                    document is None
                    or document.status != "processing"
                    or document.deleted_at is not None
                ):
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


def build_knowledge_document_delete_handler(*, session_factory, settings, search_index):
    async def handle(payload):
        from ai_seller_core.persistence.search_lifecycle import project_search_guard
        from ai_seller_core.prices.upload_storage import UploadStorageError

        project_id, deletion_id = str(payload["project_id"]), str(payload["deletion_id"])
        try:
            async with session_factory() as session, session.begin():
                plan = await document_deletion_plan(session, project_id, deletion_id)
            if plan is None:
                return
            if search_index is None:
                raise SearchIndexCleanupError("Knowledge search cleanup is unavailable")
            async with project_search_guard(session_factory, project_id, document_cleanup=True):
                async with session_factory() as session, session.begin():
                    plan = await document_deletion_plan(session, project_id, deletion_id)
                if plan is None:
                    return
                await search_index.confirm_project_writes(
                    session_factory, project_id, knowledge_only=True
                )
                await search_index.delete_knowledge_document_versions(
                    project_id=project_id,
                    document_ids={row["id"] for row in plan["documents"]},
                    legacy_ids=plan["legacy_ids"],
                    legacy_limits=plan["legacy_limits"],
                )
                for generation_id in plan["cancelled_generations"]:
                    await search_index.delete_knowledge_generation(
                        project_id=project_id, generation_id=generation_id
                    )
                await finalize_document_deletion(session_factory, settings, project_id, deletion_id)
        except (SearchIndexCleanupError, SearchIndexOperationError, UploadStorageError, OSError):
            await defer_knowledge_job(session_factory, project_id, deletion_id=deletion_id)

    return handle
