"""Durable upload verification, bounded preview and cancellation handlers."""

import json
from datetime import UTC, datetime
from pathlib import Path

from pydantic import ValidationError
from sqlalchemy import delete, select

from ai_seller_core.persistence import price_service as service
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogImportStaging,
    CatalogUploadPart,
    CatalogUploadSession,
)
from ai_seller_core.persistence.models import Project
from ai_seller_core.prices.schemas import CatalogMapping
from ai_seller_core.prices.upload_storage import LocalCatalogStorage, UploadStorageError


def build_catalog_upload_handlers(*, session_factory, settings):
    store = LocalCatalogStorage(Path(settings.catalog_upload_storage_root))

    async def verify_file(payload):
        async with session_factory() as session, session.begin():
            if (
                await session.scalar(
                    select(Project.status)
                    .where(Project.id == payload["project_id"])
                    .with_for_update(key_share=True)
                )
                != "active"
            ):
                return
            upload = await service.get_upload(
                session, payload["project_id"], payload["upload_id"], lock=True
            )
            if upload.purpose != "file" or upload.status != "verifying":
                return
            try:
                service.require_live(upload)
                parts = (
                    await session.scalars(
                        select(CatalogUploadPart)
                        .where(
                            CatalogUploadPart.project_id == upload.project_id,
                            CatalogUploadPart.upload_id == upload.id,
                        )
                        .order_by(CatalogUploadPart.part_number)
                    )
                ).all()
                if [part.part_number for part in parts] != list(range(1, upload.total_parts + 1)):
                    raise UploadStorageError("missing_parts")
                key = service.prefix(upload) + "/assembled"
                await store.assemble(
                    [(p.storage_key, p.size_bytes, p.sha256) for p in parts],
                    key=key,
                    expected_size=upload.expected_size,
                    sha256=upload.sha256,
                )
                upload.storage_key = key
                upload.status = "ready"
                upload.completed_at = datetime.now(UTC)
            except (UploadStorageError, service.CatalogUploadError) as exc:
                upload.status = "failed"
                upload.metadata_json = {"error_code": exc.code}
            upload.revision += 1

    async def verify(payload):
        async with session_factory() as session:
            async with session.begin():
                if (
                    await session.scalar(
                        select(Project.status)
                        .where(Project.id == payload["project_id"])
                        .with_for_update(key_share=True)
                    )
                    != "active"
                ):
                    return
                record = await service.get_import(
                    session, payload["project_id"], payload["import_id"], lock=True
                )
                upload = await service.get_upload(
                    session, record.project_id, payload["upload_id"], lock=True
                )
                if record.status not in service.EDITABLE or upload.status != "verifying":
                    return
                try:
                    if upload.expires_at <= datetime.now(UTC):
                        raise UploadStorageError("upload_expired")
                    parts = (
                        await session.scalars(
                            select(CatalogUploadPart)
                            .where(
                                CatalogUploadPart.project_id == record.project_id,
                                CatalogUploadPart.upload_id == upload.id,
                            )
                            .order_by(CatalogUploadPart.part_number)
                        )
                    ).all()
                    if [p.part_number for p in parts] != list(range(1, upload.total_parts + 1)):
                        raise UploadStorageError("missing_parts")
                    key = f"{service.prefix(upload)}/assembled"
                    await store.assemble(
                        [(p.storage_key, p.size_bytes, p.sha256) for p in parts],
                        key=key,
                        expected_size=upload.expected_size,
                        sha256=upload.sha256,
                    )
                    mapping = record.mapping_snapshot
                    await store.inspect_file(
                        key,
                        upload.format,
                        encoding=mapping.get("encoding", "utf-8-sig"),
                        delimiter=mapping.get("delimiter", ";"),
                        xlsx_unpacked_bytes=settings.catalog_upload_xlsx_unpacked_bytes,
                    )
                    upload.storage_key = key
                    upload.status = "ready"
                    upload.completed_at = datetime.now(UTC)
                    await session.flush()
                    statuses = (
                        await session.scalars(
                            select(CatalogUploadSession.status).where(
                                CatalogUploadSession.project_id == record.project_id,
                                CatalogUploadSession.import_id == record.id,
                            )
                        )
                    ).all()
                    if len(statuses) == len(record.manifest) and set(statuses) == {"ready"}:
                        record.status = "ready"
                except UploadStorageError as exc:
                    upload.status = "expired" if exc.code == "upload_expired" else "failed"
                    record.status = "failed"
                    record.statistics = {**record.statistics, "error_code": exc.code}
                upload.revision += 1
                record.revision += 1

    async def preview(payload):
        async with session_factory() as session:
            async with session.begin():
                if (
                    await session.scalar(
                        select(Project.status)
                        .where(Project.id == payload["project_id"])
                        .with_for_update(key_share=True)
                    )
                    != "active"
                ):
                    return
                record = await service.get_import(
                    session, payload["project_id"], payload["import_id"], lock=True
                )
                if record.status not in service.EDITABLE:
                    return
                if record.statistics.get("preview_status") != "pending":
                    return
                info = {**record.statistics}
                try:
                    mapping = CatalogMapping.model_validate(
                        {k: v for k, v in record.mapping_snapshot.items() if k != "source_revision"}
                    )
                    uploads = (
                        await session.scalars(
                            select(CatalogUploadSession)
                            .where(
                                CatalogUploadSession.project_id == record.project_id,
                                CatalogUploadSession.import_id == record.id,
                            )
                            .order_by(CatalogUploadSession.file_key)
                        )
                    ).all()
                    files = []
                    for upload in uploads:
                        if upload.status != "ready" or not upload.storage_key:
                            raise UploadStorageError("files_not_ready")
                        if upload.expires_at <= datetime.now(UTC):
                            raise UploadStorageError("upload_expired")
                        choice = next(
                            (f for f in mapping.files if f.file_key == upload.file_key), None
                        )
                        data = await store.inspect_file(
                            upload.storage_key,
                            upload.format,
                            encoding=mapping.encoding,
                            delimiter=mapping.delimiter,
                            header_row=choice.header_row if choice else 1,
                            selected_sheets=choice.sheets if choice else None,
                            xlsx_unpacked_bytes=settings.catalog_upload_xlsx_unpacked_bytes,
                        )
                        files.append(
                            {
                                "file_key": upload.file_key,
                                "filename": upload.filename,
                                "format": upload.format,
                                **data,
                            }
                        )
                        if len(json.dumps(files, ensure_ascii=False).encode()) > 256 * 1024:
                            raise UploadStorageError("preview_size_limit")
                    info.update(preview_status="ready", preview_files=files)
                except UploadStorageError as exc:
                    info.update(preview_status="failed", preview_error=exc.code, preview_files=[])
                except ValidationError:
                    info.update(
                        preview_status="failed", preview_error="invalid_mapping", preview_files=[]
                    )
                record.statistics = info
                record.revision += 1

    async def cancel(payload):
        async with session_factory() as session:
            async with session.begin():
                record = await service.get_import(
                    session, payload["project_id"], payload["import_id"], lock=True
                )
                if record.status != "cancel_requested":
                    return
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
                    await store.delete_tree(service.prefix(upload))
                    await session.execute(
                        delete(CatalogUploadPart).where(
                            CatalogUploadPart.project_id == record.project_id,
                            CatalogUploadPart.upload_id == upload.id,
                        )
                    )
                    upload.status = "cancelled"
                    upload.storage_key = None
                    upload.revision += 1
                await session.execute(
                    delete(CatalogImportStaging).where(
                        CatalogImportStaging.project_id == record.project_id,
                        CatalogImportStaging.import_id == record.id,
                    )
                )
                record.source_read_complete = record.deactivation_safe = False
                record.status = "cancelled"
                record.completed_at = datetime.now(UTC)
                record.statistics = {
                    **record.statistics,
                    "storage_released": True,
                    "stage": "cancelled",
                    "validation_status": "cancelled",
                    "finalization_ready": False,
                }
                record.revision += 1

    from ai_seller_core.jobs.catalog_import_parse import build_catalog_import_handler
    from ai_seller_core.persistence.prices import build_catalog_finalization_handler

    return {
        "upload_verify": verify_file,
        "catalog_upload_verify": verify,
        "catalog_upload_preview": preview,
        "catalog_upload_cancel": cancel,
        "catalog_import_parse": build_catalog_import_handler(
            session_factory=session_factory, settings=settings
        ),
        "catalog_import_finalize": build_catalog_finalization_handler(
            session_factory=session_factory, settings=settings
        ),
    }
