from __future__ import annotations

import codecs
import hashlib
import unicodedata
import zipfile
from pathlib import Path
from uuid import UUID, uuid4

from defusedxml import ElementTree
from defusedxml.common import DefusedXmlException
from fastapi import HTTPException
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence.access_policy import Principal, ProjectPermission, require_scopes
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.billing_models import LlmModel
from ai_seller_core.persistence.catalog_models import (
    KbDocument,
    KnowledgeGeneration,
    ProjectKnowledgeSettings,
)
from ai_seller_core.persistence.dialog_settings_service import (
    DialogSettingsRevisionConflictError,
)
from ai_seller_core.persistence.entitlements_service import check_access
from ai_seller_core.persistence.idempotency_service import execute_idempotently
from ai_seller_core.persistence.models import AuditLog, Project
from ai_seller_core.prices.upload_storage import LocalCatalogStorage, disk_io


class EmbeddingModelUnavailableError(ValueError):
    def __init__(self, model_id: str) -> None:
        super().__init__(
            f"Embedding model {model_id!r} is not active or lacks embeddings capability"
        )
        self.model_id = model_id


class KnowledgeDocumentsRequiredError(ValueError):
    pass


def _require_transaction(session: AsyncSession) -> None:
    if not session.in_transaction():
        raise RuntimeError("Knowledge settings operations require an active transaction")


async def get_active_knowledge_settings(
    session: AsyncSession,
    *,
    project_id: str,
) -> ProjectKnowledgeSettings | None:
    _require_transaction(session)
    return await session.scalar(
        select(ProjectKnowledgeSettings)
        .where(ProjectKnowledgeSettings.project_id == project_id)
        .order_by(ProjectKnowledgeSettings.revision.desc())
        .limit(1)
    )


async def get_active_knowledge_generation(
    session: AsyncSession,
    *,
    project_id: str,
    generation_id: str | None,
) -> KnowledgeGeneration | None:
    _require_transaction(session)
    if generation_id is None:
        return None
    return await session.scalar(
        select(KnowledgeGeneration).where(
            KnowledgeGeneration.project_id == project_id,
            KnowledgeGeneration.id == generation_id,
        )
    )


async def update_knowledge_settings(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    expected_revision: int,
    embedding_model_id: str | None,
    embedding_model_version: int | None,
    initialize_default: bool = False,
) -> ProjectKnowledgeSettings | None:
    _require_transaction(session)
    project = await require_project_access(
        session,
        principal,
        project_id,
        permission=ProjectPermission.MANAGE,
    )
    await session.scalar(select(Project.id).where(Project.id == project.id).with_for_update())

    current = await get_active_knowledge_settings(session, project_id=project_id)
    current_revision = current.revision if current is not None else 0
    if current_revision != expected_revision:
        raise DialogSettingsRevisionConflictError(current_revision)

    if initialize_default:
        return await ensure_embedding_settings(
            session, project_id=project_id, actor_id=principal.user_id
        )
    if (embedding_model_id is None) != (embedding_model_version is None):
        raise ValueError(
            "embedding_model_id and embedding_model_version must be set or cleared together"
        )
    if embedding_model_id is not None:
        await require_embedding_model(session, embedding_model_id, embedding_model_version)

    if (
        current is not None
        and current.embedding_model_id == embedding_model_id
        and current.embedding_model_version == embedding_model_version
    ):
        return current

    revision = current_revision + 1
    record = ProjectKnowledgeSettings(
        project_id=project_id,
        revision=revision,
        embedding_model_id=embedding_model_id,
        embedding_model_version=embedding_model_version,
        active_generation_id=(current.active_generation_id if current is not None else None),
        **(
            {
                name: getattr(current, name)
                for name in (
                    "rag_mode",
                    "search_type",
                    "relevance_threshold",
                    "max_chunks",
                    "max_chunk_chars",
                    "token_budget",
                )
            }
            if current is not None
            else {}
        ),
        created_by=principal.user_id,
    )
    session.add(record)
    session.add(
        AuditLog(
            account_id=project.account_id,
            project_id=project_id,
            actor_id=principal.user_id,
            action="project.knowledge_settings.updated",
            entity_type="project_knowledge_settings",
            entity_id=project_id,
            diff={"revision": str(revision)},
        )
    )
    await session.flush()
    return record


async def require_embedding_model(session, model_id, model_version):
    if not isinstance(model_version, int) or isinstance(model_version, bool) or model_version < 1:
        raise EmbeddingModelUnavailableError(model_id)
    model = await session.scalar(
        select(LlmModel)
        .where(
            LlmModel.model_id == model_id,
            LlmModel.version == model_version,
            LlmModel.is_active.is_(True),
        )
        .with_for_update(read=True)
    )
    if model is None or model.capabilities.get("embeddings") is not True:
        raise EmbeddingModelUnavailableError(model_id)
    return model


async def ensure_embedding_settings(session, *, project_id, actor_id=None):
    """Persist a default once, in the caller's write transaction; never used by GET."""
    _require_transaction(session)
    project = await session.scalar(
        select(Project).where(Project.id == project_id).with_for_update(key_share=True)
    )
    if project is None:
        raise LookupError("Project not found")
    current = await get_active_knowledge_settings(session, project_id=project_id)
    if current is not None:
        return current
    model = await session.scalar(
        select(LlmModel)
        .where(LlmModel.is_active.is_(True), LlmModel.capabilities.contains({"embeddings": True}))
        .order_by(LlmModel.model_id, LlmModel.version)
        .limit(1)
        .with_for_update(read=True)
    )
    record = ProjectKnowledgeSettings(
        project_id=project_id,
        revision=1,
        embedding_model_id=model.model_id if model else None,
        embedding_model_version=model.version if model else None,
        created_by=actor_id,
    )
    session.add(record)
    session.add(
        AuditLog(
            account_id=project.account_id,
            project_id=project_id,
            actor_id=actor_id,
            action="project.knowledge_settings.updated",
            entity_type="project_knowledge_settings",
            entity_id=project_id,
            diff={"revision": "1"},
        )
    )
    await session.flush()
    return record


async def embedding_domain_state(session, *, project_id, record):
    from ai_seller_core.persistence.catalog_pipeline_models import (
        CatalogGeneration,
        CatalogSettings,
    )

    settings = await session.scalar(
        select(CatalogSettings).where(CatalogSettings.project_id == project_id)
    )
    catalog = None
    if settings and settings.active_generation_id:
        catalog = await session.scalar(
            select(CatalogGeneration).where(
                CatalogGeneration.project_id == project_id,
                CatalogGeneration.id == settings.active_generation_id,
            )
        )
    selected = (
        (record.embedding_model_id, record.embedding_model_version) if record else (None, None)
    )
    knowledge = await get_active_knowledge_generation(
        session,
        project_id=project_id,
        generation_id=record.active_generation_id if record else None,
    )
    available = False
    if selected[0] is not None:
        model = await session.scalar(
            select(LlmModel).where(
                LlmModel.model_id == selected[0],
                LlmModel.version == selected[1],
                LlmModel.is_active.is_(True),
            )
        )
        available = model is not None and model.capabilities.get("embeddings") is True

    def requires(generation):
        return selected[0] is not None and (
            generation is None
            or generation.status != "active"
            or (generation.model_id, generation.model_version) != selected
        )

    return {
        "selected_model_available": available,
        "catalog_active_generation": catalog,
        "catalog_reindex_required": requires(catalog),
        "knowledge_reindex_required": requires(knowledge)
        or (
            selected[0] is not None
            and knowledge is not None
            and knowledge.manifest is not None
            and (knowledge.manifest or {}).get("approved_source_revision")
            != await knowledge_source_revision(session, project_id)
        ),
    }


async def estimate_embedding_rebuild(session, *, project_id, expected_revision, domains):
    """Read-only upper reserve bound from the active tariff; never reserves or calls an LLM."""
    from decimal import ROUND_CEILING, Decimal

    from sqlalchemy import func

    from ai_seller_core.persistence.catalog_models import CatalogSource, KbDocument, Product
    from ai_seller_core.persistence.usage_service import calculate_llm_cost

    current = await get_active_knowledge_settings(session, project_id=project_id)
    revision = current.revision if current else 0
    if revision != expected_revision:
        raise DialogSettingsRevisionConflictError(revision)
    if current is None or current.embedding_model_id is None:
        raise EmbeddingModelUnavailableError("not_selected")
    await require_embedding_model(
        session, current.embedding_model_id, current.embedding_model_version
    )
    prices = (
        await session.scalars(
            select(LlmModel).where(
                LlmModel.model_id == current.embedding_model_id, LlmModel.is_active.is_(True)
            )
        )
    ).all()
    if len(prices) != 1:
        raise ValueError("Active embedding price is ambiguous or unavailable")
    price = prices[0]
    window = price.capabilities.get("context_window_tokens")
    if not isinstance(window, int) or isinstance(window, bool) or window <= 0:
        raise ValueError("Embedding context_window_tokens must be configured")
    # Any batch of 1..32 items is covered, including per-call rounding/tier changes.
    per_item_bound = max(
        calculate_llm_cost(price, input_tokens=window * n, output_tokens=0) / Decimal(n)
        for n in range(1, 33)
    )
    results = []
    if "knowledge" in domains and await session.scalar(
        select(KbDocument.id)
        .where(
            KbDocument.project_id == project_id,
            KbDocument.status.in_(["pending", "processing"]),
        )
        .limit(1)
    ):
        raise KnowledgeDocumentsProcessingError()
    for domain in domains:
        if domain == "catalog":
            count = await session.scalar(
                select(func.count())
                .select_from(Product)
                .join(
                    CatalogSource,
                    (CatalogSource.project_id == Product.project_id)
                    & (CatalogSource.id == Product.source_id),
                )
                .where(
                    Product.project_id == project_id,
                    Product.status == "active",
                    CatalogSource.is_authoritative.is_(True),
                    CatalogSource.status == "active",
                )
            )
        else:
            count = 0
            result = await session.stream_scalars(
                select(KbDocument)
                .where(
                    KbDocument.project_id == project_id,
                    KbDocument.status == "active",
                    KbDocument.content.is_not(None),
                )
                .order_by(KbDocument.source_key, KbDocument.version.desc())
                .distinct(KbDocument.source_key)
                .execution_options(yield_per=100)
            )
            async for document in result:
                count += len(await knowledge_prepared_chunks(session, document, price))
        results.append(
            {
                "domain": domain,
                "items": count,
                "maximum_input_tokens": window * count,
                "maximum_cost": str(
                    (per_item_bound * count).quantize(Decimal("0.01"), rounding=ROUND_CEILING)
                ),
            }
        )
    return {
        "revision": revision,
        "model_id": current.embedding_model_id,
        "model_version": current.embedding_model_version,
        "price_version": price.version,
        "estimate_kind": "context_window_reserve_upper_bound",
        "price_is_fixed": False,
        "items": results,
        "source_revision": await knowledge_source_revision(session, project_id),
    }


MAX_BYTES = 50_000_000

BLOCK = 256 * 1024

PUBLIC_FIELDS = (
    "id",
    "source_key",
    "filename",
    "title",
    "format",
    "size_bytes",
    "checksum_sha256",
    "version",
    "status",
    "error_code",
    "operation_id",
    "source_metadata",
    "created_at",
    "updated_at",
)


def fail(status, code):
    raise HTTPException(status, detail=code)


def read_document(row):
    data = {name: getattr(row, name) for name in PUBLIC_FIELDS}
    data["source_metadata"] = {
        key: value
        for key, value in row.source_metadata.items()
        if key != "upload_id" and not key.startswith("_")
    }
    return data


async def authorize(session, principal, project_id, *, write=False):
    require_scopes(principal, {"projects:write" if write else "projects:read"})
    project = await require_project_access(
        session,
        principal,
        project_id,
        permission=ProjectPermission.MANAGE if write else ProjectPermission.READ,
    )
    if write:
        project = await session.scalar(
            select(Project)
            .where(Project.id == project_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        if project.status != "active":
            fail(409, "project_not_active")
    return project


async def get_document(session, project_id, document_id):
    row = await session.scalar(
        select(KbDocument).where(
            KbDocument.project_id == project_id,
            KbDocument.id == document_id,
        )
    )
    if row is None:
        fail(404, "knowledge_document_not_found")
    return row


def inspect_original(file, filename):
    if (
        not filename
        or len(filename) > 500
        or filename in {".", ".."}
        or any(c in filename for c in "/\\:")
        or any(unicodedata.category(c).startswith("C") for c in filename)
    ):
        fail(422, "knowledge_document_filename_invalid")
    format = Path(filename).suffix.lower().lstrip(".")
    if format not in {"pdf", "docx", "txt"}:
        fail(415, "knowledge_document_format_unsupported")
    file.seek(0)
    digest, size = hashlib.sha256(), 0
    head = file.read(1024)
    file.seek(0)
    decoder = codecs.getincrementaldecoder("utf-8-sig")() if format == "txt" else None
    try:
        while chunk := file.read(BLOCK):
            size += len(chunk)
            if size > MAX_BYTES:
                fail(413, "knowledge_document_limit_exceeded")
            digest.update(chunk)
            if decoder:
                text = decoder.decode(chunk)
                if any(ord(c) < 32 and c not in "\n\r\t\f" for c in text):
                    fail(415, "knowledge_document_format_unsupported")
        if decoder:
            decoder.decode(b"", final=True)
    except UnicodeDecodeError:
        fail(415, "knowledge_document_format_unsupported")
    if size == 0:
        fail(422, "knowledge_document_empty")
    if format == "pdf" and not head.startswith(b"%PDF-"):
        fail(415, "knowledge_document_format_unsupported")
    if format == "txt" and (head.startswith(b"%PDF-") or head.startswith(b"PK\x03\x04")):
        fail(415, "knowledge_document_format_unsupported")
    if format == "docx":
        if not head.startswith(b"PK\x03\x04"):
            fail(415, "knowledge_document_format_unsupported")
        try:
            file.seek(0)
            with zipfile.ZipFile(file) as archive:
                infos = archive.infolist()
                names = {i.filename for i in infos}
                if not {"[Content_Types].xml", "word/document.xml"} <= names:
                    fail(415, "knowledge_document_format_unsupported")
                if any(name.lower().endswith("vbaproject.bin") for name in names):
                    fail(415, "knowledge_document_format_unsupported")
                with archive.open("[Content_Types].xml") as content_types:
                    manifest = content_types.read(65537)
                if len(manifest) > 65536:
                    fail(413, "knowledge_document_limit_exceeded")
                types = ElementTree.fromstring(manifest)
                if not any(
                    entry.get("PartName") == "/word/document.xml"
                    and entry.get("ContentType")
                    == (
                        "application/vnd.openxmlformats-officedocument."
                        "wordprocessingml.document.main+xml"
                    )
                    for entry in types
                ):
                    fail(415, "knowledge_document_format_unsupported")
                if len(infos) > 10000 or sum(i.file_size for i in infos) > 10_000_000:
                    fail(413, "knowledge_document_limit_exceeded")
                for info in infos:
                    if (
                        info.flag_bits & 1
                        or info.filename.startswith("/")
                        or ".." in info.filename.split("/")
                    ):
                        fail(415, "knowledge_document_format_unsupported")
        except (zipfile.BadZipFile, ValueError, ElementTree.ParseError, DefusedXmlException):
            fail(415, "knowledge_document_format_unsupported")
    file.seek(0)
    return format, size, digest.hexdigest()


async def attach_document(session, principal, project_id, body, *, expected, key, settings):
    from ai_seller_core.persistence import price_service as uploads

    project = await authorize(session, principal, project_id, write=True)
    entitlement = await check_access(
        session, account_id=project.account_id, action="knowledge_base", project_id=project_id
    )
    try:
        upload_id = str(UUID(body.upload_id))
        replaces = str(UUID(body.replaces_document_id)) if body.replaces_document_id else None
    except (ValueError, TypeError):
        fail(422, "invalid_document_reference")
    if body.title is not None and len(body.title) > 500:
        fail(422, "knowledge_document_title_invalid")

    async def action():
        upload = await uploads.get_upload(session, project_id, upload_id, lock=True)
        if upload.purpose == "knowledge":
            fail(409, "upload_already_attached")
        if upload.purpose != "file" or upload.status != "ready":
            fail(409, "upload_not_ready")
        uploads.require_live(upload)
        if upload.expected_size > MAX_BYTES:
            fail(413, "knowledge_document_limit_exceeded")
        storage = LocalCatalogStorage(Path(settings.catalog_upload_storage_root))

        def inspect():
            with storage.path(upload.storage_key).open("rb") as file:
                return inspect_original(file, upload.filename)

        format, size, checksum = await disk_io(inspect)
        if size != upload.expected_size or checksum != upload.sha256:
            fail(422, "stored_file_corrupt")
        source_key, version = str(uuid4()), 1
        if replaces:
            previous = await get_document(session, project_id, replaces)
            latest = await session.scalar(
                select(func.max(KbDocument.version)).where(
                    KbDocument.project_id == project_id,
                    KbDocument.source_key == previous.source_key,
                )
            )
            if previous.version != expected or latest != expected:
                fail(409, "revision_conflict")
            source_key, version = previous.source_key, latest + 1
        else:
            count = await session.scalar(
                select(func.count(func.distinct(KbDocument.source_key))).where(
                    KbDocument.project_id == project_id
                )
            )
            plan_limit = entitlement.limits["max_kb_documents_per_project"]
            if count >= (min(100, plan_limit) if plan_limit is not None else 100):
                fail(409, "knowledge_document_quota_exceeded")
        document_id = str(uuid4())
        row = KbDocument(
            id=document_id,
            project_id=project_id,
            source_key=source_key,
            filename=upload.filename,
            title=body.title,
            format=format,
            size_bytes=size,
            checksum_sha256=checksum,
            storage_key=upload.storage_key,
            version=version,
            status="processing",
            source_metadata={"upload_id": upload.id},
        )
        session.add(row)
        job = await enqueue_job(
            session,
            project_id=project_id,
            queue="knowledge_documents",
            kind="knowledge_document_process",
            payload={"document_id": document_id},
            idempotency_key="knowledge_document:" + document_id,
            correlation_id=document_id,
        )
        row.operation_id = job.id
        upload.purpose = "knowledge"
        upload.metadata_json = {"document_id": document_id}
        upload.revision += 1
        await session.flush()
        return {
            "document_id": document_id,
            "version": version,
            "status": "processing",
            "operation_id": job.id,
        }

    data, _ = await execute_idempotently(
        session,
        scope=f"project:{project_id}",
        operation="knowledge.document.attach",
        key=key,
        request_data=body.model_dump() | {"expected": expected},
        action=action,
    )
    return data


def knowledge_chunk_budget(model=None):
    """Index chunks depend on the embedding space, not mutable runtime RAG settings."""
    budget = 4000
    window = model.capabilities.get("context_window_tokens") if model is not None else None
    if isinstance(window, int) and not isinstance(window, bool) and window > 0:
        budget = min(budget, window)
    if budget <= 32:
        raise ValueError("Embedding context cannot fit document chunks")
    return budget


async def mark_document_failed(session, *, project_id, document_id, operation_id, code):
    from sqlalchemy import delete

    from ai_seller_core.persistence.catalog_models import KbChunk

    query = select(KbDocument).where(
        KbDocument.project_id == project_id, KbDocument.operation_id == operation_id
    )
    if document_id is not None:
        query = query.where(KbDocument.id == document_id)
    document = await session.scalar(query.with_for_update())
    if document is not None and document.status == "processing":
        document.status = "failed"
        document.error_code = code
        document.content = None
        await session.execute(
            delete(KbChunk).where(
                KbChunk.project_id == project_id,
                KbChunk.document_id == document.id,
                KbChunk.generation_id.is_(None),
            )
        )


class KnowledgeSourceChangedError(ValueError):
    """The confirmed estimate no longer describes the project's documents."""


class KnowledgeDocumentsProcessingError(ValueError):
    """An indexing estimate requires extraction of all pending replacements first."""


async def knowledge_source_revision(session, project_id):
    """Revision of all document states, including replacements still being processed."""
    import hashlib
    import json

    from sqlalchemy import func

    rows = (
        await session.execute(
            select(
                KbDocument.id,
                KbDocument.source_key,
                KbDocument.version,
                KbDocument.status,
                KbDocument.checksum_sha256,
                func.md5(KbDocument.content),
                KbDocument.filename,
                KbDocument.title,
            )
            .where(KbDocument.project_id == project_id)
            .order_by(KbDocument.id)
        )
    ).all()
    return hashlib.sha256(
        json.dumps([list(row) for row in rows], ensure_ascii=False, separators=(",", ":")).encode()
    ).hexdigest()


async def knowledge_snapshot_documents(session, project_id):
    """Keep the latest usable immutable version of each source."""
    documents = (
        await session.scalars(
            select(KbDocument)
            .where(
                KbDocument.project_id == project_id,
                KbDocument.status == "active",
                KbDocument.content.is_not(None),
            )
            .distinct(KbDocument.source_key)
            .order_by(KbDocument.source_key, KbDocument.version.desc())
        )
    ).all()
    return sorted(documents, key=lambda row: row.id)


async def knowledge_prepared_chunks(session, document, model):
    """Reuse bounded source chunks when their preparation remains compatible."""
    from ai_seller_core.knowledge.chunking import prepare_chunks
    from ai_seller_core.persistence.catalog_models import KbChunk

    maximum_tokens = knowledge_chunk_budget(model)
    rows = (
        await session.scalars(
            select(KbChunk)
            .where(
                KbChunk.project_id == document.project_id,
                KbChunk.document_id == document.id,
                KbChunk.generation_id.is_(None),
            )
            .order_by(KbChunk.chunk_index)
        )
    ).all()
    if (
        rows
        and all(
            row.chunk_index == index
            and row.source_metadata.get("splitter_version") == 1
            and row.content_hash == hashlib.sha256(row.content.encode()).hexdigest()
            and type(row.source_metadata.get("text_start")) is int
            and type(row.source_metadata.get("text_end")) is int
            and 0
            <= row.source_metadata["text_start"]
            < row.source_metadata["text_end"]
            <= len(document.content or "")
            and (document.content or "")[
                row.source_metadata["text_start"] : row.source_metadata["text_end"]
            ]
            == row.content
            and len(row.content.encode()) + 32 <= maximum_tokens
            for index, row in enumerate(rows)
        )
        and not (document.content or "")[: rows[0].source_metadata["text_start"]].strip()
        and not (document.content or "")[rows[-1].source_metadata["text_end"] :].strip()
        and all(
            previous.source_metadata["text_start"] < current.source_metadata["text_start"]
            and previous.source_metadata["text_end"] < current.source_metadata["text_end"]
            and not (document.content or "")[
                previous.source_metadata["text_end"] : current.source_metadata["text_start"]
            ].strip()
            for previous, current in zip(rows[:-1], rows[1:], strict=True)
        )
    ):
        return [
            {
                "content": row.content,
                "content_hash": row.content_hash,
                "source_metadata": row.source_metadata,
            }
            for row in rows
        ]
    return prepare_chunks(
        document.content or "",
        document.source_metadata.get("_extraction_spans", []),
        max_tokens=maximum_tokens,
    )
