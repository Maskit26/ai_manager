"""Transactional price list commands; binary files never enter JSON or the model context."""

import math
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

from sqlalchemy import delete, select, text

from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence.access_policy import ProjectPermission
from ai_seller_core.persistence.authorization_service import (
    require_catalog_read_access,
    require_project_access,
)
from ai_seller_core.persistence.catalog_models import CatalogImport, CatalogSource
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogSettings,
    CatalogUploadPart,
    CatalogUploadSession,
)
from ai_seller_core.persistence.entitlements_service import check_access
from ai_seller_core.persistence.models import Account, Project
from ai_seller_core.prices.schemas import ImportCreate, SourceUpdate, UploadCreate
from ai_seller_core.prices.upload_storage import LocalCatalogStorage

EDITABLE = {"draft", "uploading", "ready"}


class CatalogUploadError(Exception):
    def __init__(self, status: int, code: str):
        super().__init__(code)
        self.status = status
        self.code = code


def precondition(value: str | None) -> int:
    if value is None:
        raise CatalogUploadError(428, "if_match_required")
    if not re.fullmatch(r'"(0|[1-9][0-9]*)"', value):
        raise CatalogUploadError(422, "invalid_if_match")
    return int(value[1:-1])


def match_revision(record, expected: int):
    if record.revision != expected:
        raise CatalogUploadError(409, "revision_conflict")


async def authorize(session, principal, project_id: str, *, write=False):
    if not write:
        return await require_catalog_read_access(session, principal, project_id)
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
            raise CatalogUploadError(409, "project_not_active")
        await check_access(
            session, account_id=project.account_id, action="configuration", project_id=project_id
        )
    return project


async def selected_source(session, project_id: str):
    settings = await session.scalar(
        select(CatalogSettings).where(CatalogSettings.project_id == project_id)
    )
    if settings and settings.source_id:
        source = await session.scalar(
            select(CatalogSource).where(
                CatalogSource.project_id == project_id, CatalogSource.id == settings.source_id
            )
        )
    else:
        source = await session.scalar(
            select(CatalogSource).where(
                CatalogSource.project_id == project_id, CatalogSource.is_authoritative.is_(True)
            )
        )
    revision = (settings.source_revision if settings else source.revision) if source else 0
    return source, settings, revision


async def catalog_settings_read(session, project_id, config):
    _, settings, _ = await selected_source(session, project_id)
    source = await session.scalar(
        select(CatalogSource).where(
            CatalogSource.project_id == project_id,
            CatalogSource.is_authoritative.is_(True),
            CatalogSource.status == "active",
        )
    )
    declared = source.mapping.get("attributes", []) if source else []
    return {
        "revision": settings.revision if settings else 0,
        "price_ttl_seconds": settings.price_ttl_seconds if settings else None,
        "stock_ttl_seconds": settings.stock_ttl_seconds if settings else None,
        "catalog_revision": settings.catalog_revision if settings else 0,
        "active_generation_id": settings.active_generation_id if settings else None,
        "filterable_attributes": sorted(
            set(declared) & set(config.meilisearch_filterable_product_attributes)
        ),
    }


async def update_catalog_settings(session, project_id, body, expected, config):
    source, settings, source_revision = await selected_source(session, project_id)
    if expected != (settings.revision if settings else 0):
        raise CatalogUploadError(409, "revision_conflict")
    changes = body.model_dump(exclude_unset=True)
    if any(
        value != (getattr(settings, key) if settings else None) for key, value in changes.items()
    ):
        if settings is None:
            settings = CatalogSettings(
                project_id=project_id,
                source_id=source.id if source else None,
                source_revision=max(source_revision, 1),
            )
            session.add(settings)
        else:
            settings.revision += 1
        for key, value in changes.items():
            setattr(settings, key, value)
        await session.flush()
    return await catalog_settings_read(session, project_id, config)


def source_read(source, revision):
    return {
        "id": source.id if source else None,
        "kind": source.kind if source else None,
        "status": source.status if source else None,
        "is_authoritative": source.is_authoritative if source else False,
        "mapping": source.mapping if source else {},
        "revision": revision,
    }


async def update_source(session, project_id: str, body: SourceUpdate, expected: int):
    old, settings, revision = await selected_source(session, project_id)
    if expected != revision:
        raise CatalogUploadError(409, "revision_conflict")
    # Keep the authoritative source and its immutable import history intact.
    source = CatalogSource(
        project_id=project_id,
        kind=body.kind,
        mapping=body.mapping.model_dump(mode="json"),
        status="inactive",
        is_authoritative=False,
        revision=revision + 1,
    )
    session.add(source)
    await session.flush()
    if settings is None:
        settings = CatalogSettings(project_id=project_id, source_revision=revision + 1)
        session.add(settings)
    else:
        settings.revision += 1
        settings.source_revision = revision + 1
    settings.source_id = source.id
    await session.flush()
    return source_read(source, settings.source_revision)


def import_read(record):
    info = record.statistics or {}
    return {
        "id": record.id,
        "revision": record.revision,
        "mode": record.mode,
        "source_id": record.source_id,
        "status": record.status,
        "stage": info.get("stage", "upload"),
        "manifest": record.manifest,
        "mapping": record.mapping_snapshot,
        "progress": {
            "read": record.total_rows,
            "processed": record.processed_rows,
            "batch": info.get("progress_revision", 0),
        },
        "statistics": {
            k: v
            for k, v in info.items()
            if k
            in {
                "read",
                "valid",
                "rejected",
                "created",
                "updated",
                "unchanged",
                "deactivated",
                "duplicates",
                "blank_rows",
                "conflicting_duplicates",
            }
        },
        "error_code": info.get("error_code"),
        "error_count": record.error_count,
        "completeness": {
            "source_read_complete": record.source_read_complete,
            "structural_error": record.structural_error,
            "deactivation_safe": record.deactivation_safe,
            "reasons": info.get("completeness_reasons", []),
        },
        "indexing": info.get("indexing", {"status": "pending", "generation_id": None}),
        "finalization_error": info.get("finalization_error"),
        "created_at": record.created_at.isoformat(),
        "completed_at": record.completed_at.isoformat() if record.completed_at else None,
        "validation_status": info.get("validation_status"),
        "finalization_ready": info.get("finalization_ready", False),
        "validation_run": info.get("validation_run"),
        "validation_started_at": info.get("validation_started_at"),
        "validated_at": info.get("validated_at"),
        "files": info.get("files", []),
    }


async def get_import(session, project_id, import_id, *, lock=False):
    query = select(CatalogImport).where(
        CatalogImport.project_id == project_id, CatalogImport.id == import_id
    )
    record = await session.scalar(
        query.with_for_update().execution_options(populate_existing=True) if lock else query
    )
    if record is None:
        raise CatalogUploadError(404, "import_not_found")
    return record


def require_editable(record):
    if record.status not in EDITABLE:
        raise CatalogUploadError(409, "import_not_editable")


async def create_import(session, project, body: ImportCreate, settings):
    await check_access(
        session, account_id=project.account_id, action="catalog_import", project_id=project.id
    )
    source, _, revision = await selected_source(session, project.id)
    if source is None:
        raise CatalogUploadError(422, "catalog_source_required")
    if revision != body.source_revision:
        raise CatalogUploadError(409, "source_revision_conflict")
    files = [f.model_dump(mode="json") for f in body.files]
    total = sum(f.size_bytes for f in body.files)
    if len(files) > settings.catalog_upload_max_files:
        raise CatalogUploadError(413, "too_many_files")
    if total > settings.catalog_upload_import_bytes or any(
        f.size_bytes > settings.catalog_upload_file_bytes for f in body.files
    ):
        raise CatalogUploadError(413, "file_quota_exceeded")
    if any(f.format != source.kind for f in body.files):
        raise CatalogUploadError(422, "source_format_mismatch")
    await session.scalar(select(Account).where(Account.id == project.account_id).with_for_update())

    project_used = await reserved_bytes(session, project_id=project.id)
    account_used = await reserved_bytes(session, account_id=project.account_id)
    if (project_used + total) * 3 > settings.catalog_upload_project_bytes or (
        account_used + total
    ) * 3 > settings.catalog_upload_account_bytes:
        raise CatalogUploadError(413, "storage_quota_exceeded")
    record = CatalogImport(
        project_id=project.id,
        source_id=source.id,
        status="draft",
        mode=body.mode,
        manifest=files,
        source_as_of=body.source_as_of,
        mapping_snapshot={**source.mapping, "source_revision": revision},
    )
    session.add(record)
    await session.flush()
    return import_read(record)


async def create_upload(session, record, body: UploadCreate, settings):
    require_editable(record)
    deadline = record.created_at + timedelta(seconds=settings.catalog_upload_ttl_seconds)
    if deadline <= datetime.now(UTC):
        raise CatalogUploadError(410, "upload_expired")
    item = next((f for f in record.manifest if f["file_key"] == body.file_key), None)
    if item is None:
        raise CatalogUploadError(422, "unknown_manifest_file")
    expected_type = (
        "text/csv"
        if item["format"] == "csv"
        else ("application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")
    )
    if body.content_type != expected_type:
        raise CatalogUploadError(415, "content_type_mismatch")
    existing = await session.scalar(
        select(CatalogUploadSession).where(
            CatalogUploadSession.project_id == record.project_id,
            CatalogUploadSession.import_id == record.id,
            CatalogUploadSession.file_key == body.file_key,
        )
    )
    if existing is not None:
        return await upload_read(session, existing)
    upload = CatalogUploadSession(
        project_id=record.project_id,
        import_id=record.id,
        file_key=body.file_key,
        filename=item["filename"],
        format=item["format"],
        content_type=body.content_type,
        expected_size=item["size_bytes"],
        sha256=item["sha256"],
        part_size=settings.catalog_upload_part_bytes,
        total_parts=math.ceil(item["size_bytes"] / settings.catalog_upload_part_bytes),
        expires_at=deadline,
    )
    session.add(upload)
    record.status = "uploading"
    record.revision += 1
    await session.flush()
    return await upload_read(session, upload)


def prefix(upload):
    return f"{UUID(upload.project_id).hex}/{UUID(upload.id).hex}"


async def get_upload(session, project_id, upload_id, *, lock=False):
    query = select(CatalogUploadSession).where(
        CatalogUploadSession.project_id == project_id, CatalogUploadSession.id == upload_id
    )
    upload = await session.scalar(
        query.with_for_update().execution_options(populate_existing=True) if lock else query
    )
    if upload is None:
        raise CatalogUploadError(404, "upload_not_found")
    return upload


def require_live(upload):
    if upload.expires_at <= datetime.now(UTC) or upload.status == "expired":
        raise CatalogUploadError(410, "upload_expired")


async def upload_read(session, upload):
    parts = (
        await session.scalars(
            select(CatalogUploadPart.part_number)
            .where(
                CatalogUploadPart.project_id == upload.project_id,
                CatalogUploadPart.upload_id == upload.id,
            )
            .order_by(CatalogUploadPart.part_number)
        )
    ).all()
    received = set(parts)
    return {
        "upload_id": upload.id,
        "import_id": upload.import_id,
        "purpose": upload.purpose,
        "error_code": upload.metadata_json.get("error_code"),
        "file_key": upload.file_key,
        "filename": upload.filename,
        "format": upload.format,
        "content_type": upload.content_type,
        "expected_size": upload.expected_size,
        "received_size": upload.received_size,
        "part_size": upload.part_size,
        "total_parts": upload.total_parts,
        "received_parts": upload.received_parts,
        "accepted_parts": parts,
        "missing_parts": [n for n in range(1, upload.total_parts + 1) if n not in received],
        "revision": upload.revision,
        "status": upload.status,
        "expires_at": upload.expires_at.isoformat(),
    }


async def queue_command(session, record, kind: str, *, upload=None):
    job = await enqueue_job(
        session,
        project_id=record.project_id,
        queue="catalog_upload",
        kind=kind,
        payload={"import_id": record.id, **({"upload_id": upload.id} if upload else {})},
        idempotency_key=f"{kind}:{upload.id if upload else record.id}:{record.revision}",
        correlation_id=str(uuid4()),
    )
    return {"operation_id": job.id}


async def complete_upload(session, record, upload, expected):
    require_editable(record)
    require_live(upload)
    match_revision(upload, expected)
    if upload.status != "uploading":
        raise CatalogUploadError(409, "upload_not_uploading")
    if upload.received_parts != upload.total_parts or upload.received_size != upload.expected_size:
        raise CatalogUploadError(422, "missing_parts")
    upload.status = "verifying"
    upload.revision += 1
    record.revision += 1
    return await queue_command(session, record, "catalog_upload_verify", upload=upload)


async def cleanup_catalog_uploads(session_factory, settings, storage: LocalCatalogStorage):
    """Keep terminal metadata, remove binaries/part rows only under the same locks as writers."""
    now = datetime.now(UTC)
    async with session_factory() as session:
        async with session.begin():
            ids = (
                await session.scalars(
                    select(CatalogImport.id)
                    .where(
                        CatalogImport.manifest != [],
                        CatalogImport.statistics["storage_released"].as_boolean().is_not(True),
                        CatalogImport.created_at
                        <= now - timedelta(seconds=settings.catalog_upload_ttl_seconds),
                        ~CatalogImport.status.in_(["processing", "pending", "cancel_requested"]),
                    )
                    .limit(100)
                )
            ).all()
    count = 0
    for import_id in ids:
        async with session_factory() as session:
            async with session.begin():
                record = await session.scalar(
                    select(CatalogImport).where(CatalogImport.id == import_id).with_for_update()
                )
                if record is None or record.statistics.get("storage_released"):
                    continue
                if record.status in {"processing", "pending", "cancel_requested"}:
                    continue
                uploads = (
                    await session.scalars(
                        select(CatalogUploadSession)
                        .where(
                            CatalogUploadSession.project_id == record.project_id,
                            CatalogUploadSession.import_id == record.id,
                        )
                        .with_for_update()
                    )
                ).all()
                # Claim expiration durably before any irreversible filesystem deletion.
                for upload in uploads:
                    upload.status = "expired"
                    upload.revision += 1
                if record.status in EDITABLE:
                    record.status = "failed"
                    record.statistics = {**record.statistics, "error_code": "upload_expired"}
                record.statistics = {**record.statistics, "storage_cleanup_pending": True}
                record.revision += 1
        async with session_factory() as session:
            async with session.begin():
                record = await session.scalar(
                    select(CatalogImport).where(CatalogImport.id == import_id).with_for_update()
                )
                if record is None or record.statistics.get("storage_released"):
                    continue
                if not record.statistics.get("storage_cleanup_pending"):
                    continue
                uploads = (
                    await session.scalars(
                        select(CatalogUploadSession)
                        .where(
                            CatalogUploadSession.project_id == record.project_id,
                            CatalogUploadSession.import_id == record.id,
                        )
                        .with_for_update()
                    )
                ).all()
                for upload in uploads:
                    await storage.delete_tree(prefix(upload))
                    await session.execute(
                        delete(CatalogUploadPart).where(
                            CatalogUploadPart.project_id == record.project_id,
                            CatalogUploadPart.upload_id == upload.id,
                        )
                    )
                    upload.storage_key = None
                record.statistics = {
                    **record.statistics,
                    "storage_released": True,
                    "storage_cleanup_pending": False,
                }
                record.revision += 1
                count += 1
    return count


async def reserved_bytes(session, *, project_id=None, account_id=None):
    scope = "project_id" if project_id is not None else "account_id"
    identity = project_id if project_id is not None else account_id
    # Catalog manifests reserve space even before a session is created. Do not count
    # their sessions twice; standalone/attached files reserve directly on the session.
    return await session.scalar(
        text(
            "SELECT (SELECT coalesce(sum((f->>'size_bytes')::bigint),0) "
            "FROM catalog_imports ci JOIN projects p ON p.id=ci.project_id "
            "CROSS JOIN LATERAL jsonb_array_elements(ci.manifest) f "
            f"WHERE p.{scope if scope == 'account_id' else 'id'}=:identity "
            "AND coalesce((ci.statistics->>'storage_released')::boolean,false)=false) "
            "+ (SELECT coalesce(sum(u.expected_size),0) FROM catalog_upload_sessions u "
            "JOIN projects p ON p.id=u.project_id "
            f"WHERE p.{scope if scope == 'account_id' else 'id'}=:identity "
            "AND u.import_id IS NULL AND u.status NOT IN ('expired','cancelled'))"
        ),
        {"identity": identity},
    )


async def create_file_upload(session, project, body, settings, expected):
    if body.purpose == "catalog":
        record = await get_import(session, project.id, body.import_id, lock=True)
        match_revision(record, expected)
        return await create_upload(
            session,
            record,
            UploadCreate(file_key=body.file_key, content_type=body.content_type),
            settings,
        )
    if expected != 0:
        raise CatalogUploadError(409, "revision_conflict")
    if body.size_bytes > settings.catalog_upload_file_bytes:
        raise CatalogUploadError(413, "file_too_large")
    # Account lock serializes reservations across projects of the same account.
    from ai_seller_core.persistence.models import Account

    await session.scalar(
        select(Account.id).where(Account.id == project.account_id).with_for_update()
    )
    project_bytes = await reserved_bytes(session, project_id=project.id)
    account_bytes = await reserved_bytes(session, account_id=project.account_id)
    if (
        3 * (project_bytes + body.size_bytes) > settings.catalog_upload_project_bytes
        or 3 * (account_bytes + body.size_bytes) > settings.catalog_upload_account_bytes
    ):
        raise CatalogUploadError(409, "storage_quota_exceeded")
    suffix = Path(body.filename).suffix.lstrip(".").lower()
    upload = CatalogUploadSession(
        project_id=project.id,
        purpose="file",
        import_id=None,
        file_key=str(uuid4()),
        filename=body.filename,
        format=suffix if 0 < len(suffix) <= 10 else "binary",
        content_type=body.content_type,
        expected_size=body.size_bytes,
        sha256=body.sha256,
        part_size=settings.catalog_upload_part_bytes,
        total_parts=math.ceil(body.size_bytes / settings.catalog_upload_part_bytes),
        expires_at=datetime.now(UTC) + timedelta(seconds=settings.catalog_upload_ttl_seconds),
    )
    session.add(upload)
    await session.flush()
    return await upload_read(session, upload)


async def editable_record(session, project_id, upload):
    if upload.import_id is None:
        return None
    record = await get_import(session, project_id, upload.import_id, lock=True)
    return record


async def complete_file_upload(session, upload, expected):
    if upload.import_id:
        record = await editable_record(session, upload.project_id, upload)
        return await complete_upload(session, record, upload, expected)
    require_live(upload)
    match_revision(upload, expected)
    if upload.status != "uploading":
        raise CatalogUploadError(409, "upload_not_uploading")
    if upload.received_parts != upload.total_parts or upload.received_size != upload.expected_size:
        raise CatalogUploadError(422, "missing_parts")
    upload.status = "verifying"
    upload.revision += 1
    job = await enqueue_job(
        session,
        project_id=upload.project_id,
        queue="catalog_upload",
        kind="upload_verify",
        payload={"upload_id": upload.id},
        idempotency_key="upload_verify:" + upload.id,
        correlation_id=upload.id,
    )
    return {"operation_id": job.id}


async def cleanup_uploads(factory, settings, storage):
    """Retain attached files; expire unbound sessions under the same writer locks."""
    from ai_seller_core.persistence.models import Project

    async with factory() as session, session.begin():
        ids = (
            await session.execute(
                select(CatalogUploadSession.project_id, CatalogUploadSession.id).where(
                    CatalogUploadSession.purpose == "file",
                    CatalogUploadSession.expires_at <= datetime.now(UTC),
                )
            )
        ).all()
        for project_id, upload_id in ids:
            await session.scalar(
                select(Project.id).where(Project.id == project_id).with_for_update()
            )
            upload = await get_upload(session, project_id, upload_id, lock=True)
            if upload.purpose != "file":
                continue
            upload.status = "expired"
            upload.revision += 1
            await storage.delete_tree(prefix(upload))
            await session.execute(
                delete(CatalogUploadPart).where(CatalogUploadPart.upload_id == upload.id)
            )
