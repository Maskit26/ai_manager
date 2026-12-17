"""Leased, fenced, batched staging. Publishing products belongs to the finalizer."""

import csv
import json
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4
from zoneinfo import ZoneInfo

from sqlalchemy import delete, func, insert, select, text
from sqlalchemy.exc import DBAPIError

from ai_seller_core.catalog.normalization import DATES, Cell, normalize_row
from ai_seller_core.catalog.readers import FileRows
from ai_seller_core.catalog.upload_storage import (
    LocalCatalogStorage,
    UploadStorageError,
    disk_io,
    safe_cell,
)
from ai_seller_core.jobs.context import job_execution
from ai_seller_core.persistence import catalog_upload_service as uploads
from ai_seller_core.persistence.catalog_models import CatalogImportError
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogImportStaging,
    CatalogUploadSession,
)
from ai_seller_core.persistence.catalog_validation import (
    DUPLICATES_SQL,
    parse_mapping,
    validate_relations,
)
from ai_seller_core.persistence.entitlements_service import EntitlementAccessError, check_access
from ai_seller_core.persistence.models import BackgroundJob, Project


def prepare_dates(row, columns, timezone):
    cells = list(row.cells)
    for field in DATES & columns.keys():
        index = columns[field] - 1
        if index >= len(cells):
            continue
        cell = cells[index]
        if isinstance(cell.value, datetime) and cell.value.tzinfo is None:
            value = cell.value
            aware = value.replace(tzinfo=timezone)
            # Do not silently choose a side of an ambiguous/nonexistent DST local timestamp.
            if (
                aware.utcoffset() == value.replace(tzinfo=timezone, fold=1).utcoffset()
                and aware.astimezone(UTC).astimezone(timezone).replace(tzinfo=None) == value
            ):
                cells[index] = Cell(aware, cell.formula, cell.number_format)
    return cells


def build_catalog_import_handler(*, session_factory, settings):
    async def parse(payload):
        context = job_execution.get()
        if context is None:
            raise RuntimeError("Catalog validation requires a trusted worker execution context")
        project_id, import_id = payload["project_id"], payload["import_id"]
        run = uuid4().hex
        deadline = time.monotonic() + settings.catalog_parse_timeout_seconds
        store = LocalCatalogStorage(Path(settings.catalog_upload_storage_root))

        async def assert_lease(session):
            job = await session.scalar(
                select(BackgroundJob)
                .where(BackgroundJob.project_id == project_id, BackgroundJob.id == context.id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
            if (
                job is None
                or job.status != "processing"
                or job.lease_owner != context.owner
                or job.attempts != context.attempt
                or job.lease_until <= datetime.now(UTC)
            ):
                raise RuntimeError("Catalog validation lease lost")

        async def owned(session, *, initializing=False):
            # Match API's parent-before-child lock order. Staging INSERTs also take a
            # project FK key-share lock; taking the import first can deadlock with cancel.
            await session.scalar(
                select(Project).where(Project.id == project_id).with_for_update(key_share=True)
            )
            record = await uploads.get_import(session, project_id, import_id, lock=True)
            info = record.statistics
            if (
                record.status not in {"pending", "processing"}
                or info.get("validation_request") != payload.get("request")
                or info.get("parse_job_id") != context.id
            ):
                return None
            await assert_lease(session)
            if not initializing and info.get("validation_run") != run:
                return None
            return record

        async def counts(session, record):
            rows = dict(
                (
                    await session.execute(
                        select(CatalogImportStaging.status, func.count())
                        .where(
                            CatalogImportStaging.project_id == project_id,
                            CatalogImportStaging.import_id == import_id,
                        )
                        .group_by(CatalogImportStaging.status)
                    )
                ).all()
            )
            read = sum(rows.values())
            record.total_rows = record.processed_rows = read
            record.error_count = await session.scalar(
                select(func.count())
                .select_from(CatalogImportError)
                .where(
                    CatalogImportError.project_id == project_id,
                    CatalogImportError.import_id == import_id,
                )
            )
            record.statistics = {
                **record.statistics,
                "read": read,
                "valid": rows.get("valid", 0),
                "rejected": rows.get("rejected", 0),
                "duplicates": rows.get("duplicate", 0),
            }
            grouped = (
                await session.execute(
                    select(
                        CatalogImportStaging.upload_id,
                        CatalogImportStaging.sheet_name,
                        CatalogImportStaging.status,
                        func.count(),
                    )
                    .where(
                        CatalogImportStaging.project_id == project_id,
                        CatalogImportStaging.import_id == import_id,
                    )
                    .group_by(
                        CatalogImportStaging.upload_id,
                        CatalogImportStaging.sheet_name,
                        CatalogImportStaging.status,
                    )
                )
            ).all()
            for report in reports:
                upload = by_key.get(report["file_key"])
                for sheet in report["sheets"]:
                    sheet.update(valid=0, rejected=0, duplicates=0)
                for upload_id, name, status, count in grouped:
                    if upload is None or upload.id != upload_id:
                        continue
                    sheet = next(
                        (s for s in report["sheets"] if s["name"] == safe_cell(name)), None
                    )
                    if sheet is None:
                        sheet = {
                            "name": safe_cell(name),
                            "read": 0,
                            "valid": 0,
                            "rejected": 0,
                            "duplicates": 0,
                        }
                        report["sheets"].append(sheet)
                    sheet[
                        {"valid": "valid", "rejected": "rejected", "duplicate": "duplicates"}[
                            status
                        ]
                    ] += count
                for sheet in report["sheets"]:
                    sheet["read"] = sheet["valid"] + sheet["rejected"] + sheet["duplicates"]
                for field in ("read", "valid", "rejected", "duplicates"):
                    report[field] = sum(sheet[field] for sheet in report["sheets"])
            record.statistics = {
                **record.statistics,
                "files": reports,
                "blank_rows": sum(r.get("blank_rows", 0) for r in reports),
            }

        async def fail(code, upload=None, number=None):
            async with session_factory() as session, session.begin():
                record = await owned(session)
                if record is None:
                    return
                row = record.processed_rows + 1
                session.add(
                    CatalogImportError(
                        project_id=project_id,
                        import_id=import_id,
                        upload_id=upload.id if upload else None,
                        row_number=row,
                        source_row_number=number,
                        error_code=code,
                        error_message="Полный разбор источника не завершён.",
                        category="completeness-critical",
                        details=[
                            {
                                "field": None,
                                "code": code,
                                "message": "Полный разбор источника не завершён.",
                                "severity": "error",
                            }
                        ],
                    )
                )
                record.status = "failed"
                for report in reports:
                    if upload and report["file_key"] == upload.file_key:
                        report["status"] = "failed"
                    elif report["status"] == "pending":
                        report["status"] = "not_scanned"
                record.structural_error = True
                record.source_read_complete = all_read
                record.deactivation_safe = False
                record.statistics = {
                    **record.statistics,
                    "stage": "validation_failed",
                    "validation_status": "failed",
                    "error_code": code,
                    "finalization_ready": False,
                    "completeness_reasons": [code],
                    "validated_at": datetime.now(UTC).isoformat(),
                }
                await session.flush()
                await counts(session, record)
                record.revision += 1

        async with session_factory() as session, session.begin():
            record = await owned(session, initializing=True)
            if record is None:
                return
            mapping, choices = parse_mapping(record)
            for model in (CatalogImportError, CatalogImportStaging):
                await session.execute(
                    delete(model).where(
                        model.project_id == project_id, model.import_id == import_id
                    )
                )
            record.status = "processing"
            record.total_rows = record.processed_rows = record.error_count = 0
            record.statistics = {
                **record.statistics,
                "validation_run": run,
                "validation_status": "processing",
                "validation_started_at": datetime.now(UTC).isoformat(),
                "stage": "parsing",
                "files": [],
                "read": 0,
                "valid": 0,
                "rejected": 0,
                "duplicates": 0,
                "blank_rows": 0,
                "progress_revision": 0,
            }
            record.revision += 1
            manifest = list(record.manifest)
            files = (
                await session.scalars(
                    select(CatalogUploadSession).where(
                        CatalogUploadSession.project_id == project_id,
                        CatalogUploadSession.import_id == import_id,
                    )
                )
            ).all()
            by_key = {file.file_key: file for file in files}
            timezone = ZoneInfo(record.statistics.get("date_timezone", "UTC"))
            project = await session.get(Project, project_id)
            account_id = project.account_id

        current, reader, row_number, all_read = None, None, 0, False
        reports = [
            {
                "file_key": item["file_key"],
                "filename": safe_cell(item["filename"]),
                "format": item["format"],
                "status": "pending",
                "sheets": [],
            }
            for item in manifest
        ]
        try:
            async with session_factory() as session, session.begin():
                await check_access(
                    session, account_id=account_id, action="catalog_import", project_id=project_id
                )
            for item in manifest:
                current = by_key.get(item["file_key"])
                if current is None or current.status != "ready" or not current.storage_key:
                    raise UploadStorageError("files_not_ready")
                if current.expires_at <= datetime.now(UTC):
                    raise UploadStorageError("upload_expired")
                choice = choices[current.file_key]
                await store.inspect_file(
                    current.storage_key,
                    current.format,
                    encoding=mapping.encoding,
                    delimiter=mapping.delimiter,
                    header_row=choice.header_row,
                    selected_sheets=choice.sheets or None,
                    xlsx_unpacked_bytes=settings.catalog_upload_xlsx_unpacked_bytes,
                )
                reader = FileRows(
                    store.path(current.storage_key), current, mapping, choice, deadline
                )
                report = next(item for item in reports if item["file_key"] == current.file_key)
                report["status"] = "processing"
                while True:
                    if time.monotonic() > deadline:
                        raise UploadStorageError("parse_time_limit")
                    batch = await disk_io(
                        reader.take,
                        min(
                            settings.catalog_parse_batch_rows,
                            max(1, settings.catalog_upload_rows - row_number),
                        ),
                        settings.catalog_parse_batch_bytes,
                    )
                    staging, errors = [], []
                    for row in batch:
                        if row_number >= settings.catalog_upload_rows:
                            raise UploadStorageError("row_limit_exceeded")
                        row_number += 1
                        normalized = normalize_row(
                            prepare_dates(row, choice.columns, timezone),
                            columns=choice.columns,
                            decimal_separator=mapping.decimal_separator,
                            group_separator=mapping.group_separator,
                            default_currency=mapping.default_currency,
                            empty_policy=choice.empty_values,
                        )
                        if row.invalid_width:
                            normalized.errors.append(
                                {
                                    "field": None,
                                    "code": "column_count_mismatch",
                                    "message": "Количество колонок не соответствует заголовку.",
                                    "severity": "error",
                                }
                            )
                        staging.append(
                            {
                                "id": str(uuid4()),
                                "project_id": project_id,
                                "import_id": import_id,
                                "upload_id": current.id,
                                "row_number": row_number,
                                "sheet_name": row.sheet,
                                "source_row_number": row.number,
                                "external_id": normalized.values.get("external_id"),
                                "normalized": normalized.values,
                                "present_fields": normalized.present_fields,
                                "status": "rejected" if normalized.errors else "valid",
                            }
                        )
                        if normalized.errors:
                            primary = normalized.errors[0]
                            errors.append(
                                {
                                    "id": str(uuid4()),
                                    "project_id": project_id,
                                    "import_id": import_id,
                                    "upload_id": current.id,
                                    "row_number": row_number,
                                    "sheet_name": row.sheet,
                                    "source_row_number": row.number,
                                    "error_code": primary["code"],
                                    "field_name": primary["field"],
                                    "error_message": primary["message"],
                                    "category": "completeness-critical",
                                    "details": normalized.errors,
                                }
                            )
                    async with session_factory() as session, session.begin():
                        record = await owned(session)
                        if record is None:
                            return
                        if staging:
                            await session.execute(insert(CatalogImportStaging), staging)
                        if errors:
                            await session.execute(insert(CatalogImportError), errors)
                        report["sheets"] = [
                            {"name": safe_cell(name), "read": count}
                            for name, count in reader.sheets.items()
                        ]
                        record.total_rows = record.processed_rows = row_number
                        record.error_count += len(errors)
                        record.statistics = {
                            **record.statistics,
                            "files": reports,
                            "read": row_number,
                            "valid": record.statistics.get("valid", 0) + len(staging) - len(errors),
                            "rejected": record.statistics.get("rejected", 0) + len(errors),
                            "progress_revision": record.statistics.get("progress_revision", 0) + 1,
                            "blank_rows": sum(r.get("blank_rows", 0) for r in reports),
                        }
                        await session.flush()
                        await assert_lease(session)
                    if reader.finished:
                        report["status"] = "validated"
                        report["blank_rows"] = reader.blank_rows
                        break
                await disk_io(reader.close)
                reader = None

            all_read = True
            async with session_factory() as session, session.begin():
                record = await owned(session)
                if record is None:
                    return
                # Bound each SQL validation phase below the lease heartbeat interval.
                timeout = max(1000, min(15000, settings.job_lease_seconds * 1000 // 4))
                await session.execute(
                    text("SELECT set_config('statement_timeout', :value, true)"),
                    {"value": str(timeout)},
                )
                detail = {
                    "field": "external_id",
                    "code": "conflicting_duplicate",
                    "message": "Один внешний ID содержит разные данные.",
                    "severity": "error",
                }
                await session.execute(
                    text(DUPLICATES_SQL),
                    {
                        "project": project_id,
                        "import": import_id,
                        "message": detail["message"],
                        "details": json.dumps([detail]),
                    },
                )
                await validate_relations(session, record)
                await counts(session, record)
                conflicts = await session.scalar(
                    select(func.count())
                    .select_from(CatalogImportError)
                    .where(
                        CatalogImportError.project_id == project_id,
                        CatalogImportError.import_id == import_id,
                        CatalogImportError.error_code == "conflicting_duplicate",
                    )
                )
                reasons = ["rejected_rows"] if record.error_count else []
                if (
                    record.mode == "snapshot"
                    and record.total_rows == 0
                    and not record.confirm_empty_snapshot
                ):
                    reasons.append("empty_snapshot_confirmation_required")
                record.status = "validated"
                record.source_read_complete = True
                record.structural_error = False
                record.deactivation_safe = not reasons
                record.statistics = {
                    **record.statistics,
                    "stage": "validated",
                    "files": reports,
                    "conflicting_duplicates": conflicts,
                    "completeness_reasons": reasons,
                    "finalization_ready": not reasons if record.mode == "snapshot" else True,
                    "validation_status": "requires_confirmation"
                    if "empty_snapshot_confirmation_required" in reasons
                    else ("has_errors" if record.error_count else "passed"),
                    "validated_at": datetime.now(UTC).isoformat(),
                }
                record.revision += 1
                await session.flush()
                await assert_lease(session)
        except UploadStorageError as exc:
            await fail(exc.code, current)
        except EntitlementAccessError:
            await fail("catalog_entitlement_unavailable", current)
        except DBAPIError as exc:
            if getattr(exc.orig, "sqlstate", None) == "57014":
                await fail("validation_time_limit", current)
            else:
                # SQLAlchemy exceptions can embed normalized supplier rows in their parameters.
                # Keep retry semantics while removing those values from the worker traceback.
                state = getattr(exc.orig, "sqlstate", None) or "unknown"
                raise RuntimeError(f"Catalog staging database operation failed ({state})") from None
        except (ValueError, UnicodeError, OSError, csv.Error):
            # Supplier data and filesystem paths never become exception text in worker logs.
            await fail("invalid_catalog_file", current)
        finally:
            if reader is not None:
                await disk_io(reader.close)

    return parse
