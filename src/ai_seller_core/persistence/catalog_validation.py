"""Start/inspect staged validation. No product mutation or search indexing."""

import json
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from pydantic import ValidationError
from sqlalchemy import delete, func, select, text

from ai_seller_core.catalog.schemas import CatalogMapping
from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence import catalog_upload_service as uploads
from ai_seller_core.persistence.catalog_models import CatalogImport, CatalogImportError
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogImportStaging,
    CatalogUploadSession,
)
from ai_seller_core.persistence.entitlements_service import check_access
from ai_seller_core.persistence.models import BackgroundJob, Project
from ai_seller_core.persistence.safe_json import redact_sensitive_data


def parse_mapping(record):
    try:
        mapping = CatalogMapping.model_validate(
            {k: v for k, v in record.mapping_snapshot.items() if k != "source_revision"}
        )
    except ValidationError as exc:
        raise uploads.CatalogUploadError(422, "invalid_mapping") from exc
    choices = {f.file_key: f for f in mapping.files}
    for file in record.manifest:
        choice = choices.get(file["file_key"])
        if choice is None or not {"external_id", "name"} <= choice.columns.keys():
            raise uploads.CatalogUploadError(422, "mapping_required")
        if file["format"] == "xlsx" and not choice.sheets:
            raise uploads.CatalogUploadError(422, "explicit_sheets_required")
        if file["format"] == "csv" and choice.sheets not in ([], [""]):
            raise uploads.CatalogUploadError(422, "invalid_sheet_selection")
    return mapping, choices


async def start_validation(session, project_id, import_id, expected, body, settings):
    record = await uploads.get_import(session, project_id, import_id, lock=True)
    uploads.match_revision(record, expected)
    if record.status not in {"ready", "validated", "failed"}:
        raise uploads.CatalogUploadError(409, "import_not_ready")
    project = await session.get(Project, project_id)
    await check_access(
        session, account_id=project.account_id, action="catalog_import", project_id=project_id
    )
    if await session.scalar(
        select(CatalogImport.id)
        .where(
            CatalogImport.project_id == project_id,
            CatalogImport.id != import_id,
            CatalogImport.status.in_(["pending", "processing"]),
        )
        .limit(1)
    ):
        raise uploads.CatalogUploadError(409, "import_in_progress")
    count = await session.scalar(
        select(func.count())
        .select_from(BackgroundJob)
        .where(
            BackgroundJob.project_id == project_id,
            BackgroundJob.kind == "catalog_import_parse",
            BackgroundJob.created_at >= datetime.now(UTC) - timedelta(hours=1),
        )
    )
    if count >= settings.catalog_import_starts_per_hour:
        raise uploads.CatalogUploadError(429, "import_start_rate_exceeded")
    _, catalog_settings, revision = await uploads.selected_source(session, project_id)
    if record.mapping_snapshot.get("source_revision") != revision:
        raise uploads.CatalogUploadError(409, "source_revision_conflict")
    parse_mapping(record)
    files = (
        await session.scalars(
            select(CatalogUploadSession).where(
                CatalogUploadSession.project_id == project_id,
                CatalogUploadSession.import_id == import_id,
            )
        )
    ).all()
    if len(files) != len(record.manifest) or any(
        f.status != "ready" or not f.storage_key for f in files
    ):
        raise uploads.CatalogUploadError(409, "files_not_ready")
    for file in files:
        uploads.require_live(file)
    token = uuid4().hex
    record.status = "pending"
    record.confirm_empty_snapshot = body.confirm_empty_snapshot
    record.total_rows = record.processed_rows = record.error_count = 0
    record.source_read_complete = record.structural_error = record.deactivation_safe = False
    record.completed_at = None
    record.statistics = {
        "stage": "parsing",
        "validation_request": token,
        "validation_status": "pending",
        "finalization_ready": False,
        "date_timezone": project.timezone,
        "base_catalog_revision": catalog_settings.catalog_revision if catalog_settings else 1,
    }
    record.revision += 1
    for model in (CatalogImportError, CatalogImportStaging):
        await session.execute(
            delete(model).where(model.project_id == project_id, model.import_id == import_id)
        )
    job = await enqueue_job(
        session,
        project_id=project_id,
        queue="catalog_import",
        kind="catalog_import_parse",
        payload={"import_id": import_id, "request": token},
        idempotency_key=f"catalog-parse:{import_id}:{token}",
        correlation_id=str(uuid4()),
    )
    record.statistics = {**record.statistics, "parse_job_id": job.id}
    return {"operation_id": job.id}


async def reset_mapping_validation(session, record):
    """A changed mapping invalidates previous staging and its report atomically."""
    for model in (CatalogImportError, CatalogImportStaging):
        await session.execute(
            delete(model).where(model.project_id == record.project_id, model.import_id == record.id)
        )
    record.statistics = {}
    record.source_read_complete = record.structural_error = record.deactivation_safe = False
    record.total_rows = record.processed_rows = record.error_count = 0
    if record.status in {"failed", "validated"}:
        record.status = "ready"


def error_read(error, upload):
    return {
        "id": error.id,
        "row_number": error.row_number,
        "file_key": upload.file_key if upload else None,
        "filename": redact_sensitive_data(upload.filename, mask_personal_data=True)
        if upload
        else None,
        "sheet_name": redact_sensitive_data(error.sheet_name, mask_personal_data=True),
        "source_row_number": error.source_row_number,
        "field": error.field_name,
        "code": error.error_code,
        "message": error.error_message,
        "severity": "error",
        "blocks_snapshot": error.blocks_snapshot,
        "details": error.details,
    }


def errors_query(project_id, import_id):
    return (
        select(CatalogImportError, CatalogUploadSession)
        .outerjoin(
            CatalogUploadSession,
            (CatalogUploadSession.project_id == CatalogImportError.project_id)
            & (CatalogUploadSession.import_id == CatalogImportError.import_id)
            & (CatalogUploadSession.id == CatalogImportError.upload_id),
        )
        .where(
            CatalogImportError.project_id == project_id, CatalogImportError.import_id == import_id
        )
    )


# Exact JSONB equality avoids a collision-prone text hash for commercial duplicate detection.
DUPLICATES_SQL = """
WITH groups AS MATERIALIZED (
 SELECT external_id, min(row_number) keeper,
   bool_and(status='valid') AND count(DISTINCT normalized)=1
      AND count(DISTINCT present_fields)=1 identical
 FROM catalog_import_staging WHERE project_id=:project AND import_id=:import
 AND external_id IS NOT NULL GROUP BY external_id HAVING count(*)>1
), changed AS (
 UPDATE catalog_import_staging s SET status=CASE WHEN g.identical THEN 'duplicate' ELSE
'rejected' END
 FROM groups g WHERE s.project_id=:project AND s.import_id=:import AND
s.external_id=g.external_id
 AND (NOT g.identical OR s.row_number<>g.keeper) RETURNING s.*
)
INSERT INTO catalog_import_errors AS e
(id,project_id,import_id,upload_id,row_number,source_row_number,sheet_name,field_name,
 error_code,error_message,category,details)
SELECT
gen_random_uuid()::text,s.project_id,s.import_id,s.upload_id,s.row_number,s.source_row_number,
s.sheet_name,'external_id','conflicting_duplicate',:message,'completeness-critical',CAST(:details
AS jsonb)
FROM changed s JOIN groups g ON s.external_id=g.external_id WHERE NOT g.identical
ON CONFLICT (project_id,import_id,row_number) DO UPDATE SET
error_code=excluded.error_code,error_message=excluded.error_message,field_name=excluded.field_name,
 category=excluded.category,details=e.details || excluded.details
"""


async def reject_rows(session, project_id, import_id, where_sql, code, field):
    """where_sql is a server-owned constant, never a request/model expression."""
    detail = {
        "field": field,
        "code": code,
        "message": "Некорректная связь с родительским товаром.",
        "severity": "error",
    }
    await session.execute(
        text(
            """
        WITH changed AS (UPDATE catalog_import_staging s SET status='rejected'
          WHERE s.project_id=:project AND s.import_id=:import AND s.status='valid' AND (
        """
            + where_sql
            + """) RETURNING s.*)
        INSERT INTO catalog_import_errors (id,project_id,import_id,upload_id,row_number,
source_row_number,sheet_name,field_name,error_code,error_message,category,details)
        SELECT gen_random_uuid()::text,project_id,import_id,upload_id,row_number,
source_row_number,sheet_name,:field,:code,:message,'completeness-critical',CAST(:details
AS jsonb)
        FROM changed
        ON CONFLICT (project_id,import_id,row_number) DO NOTHING
        """
        ),
        {
            "project": project_id,
            "import": import_id,
            "code": code,
            "field": field,
            "message": detail["message"],
            "details": json.dumps([detail]),
        },
    )


async def validate_relations(session, record):
    # Without a mapped parent field every staged row is a root. The merged patch
    # graph is still checked at finalization; avoid a large recursive anti-join here.
    if not any(
        "parent_external_id" in item.get("columns", {})
        for item in record.mapping_snapshot.get("files", [])
    ):
        return
    await reject_rows(
        session,
        record.project_id,
        record.id,
        "s.normalized->>'parent_external_id'=s.external_id",
        "self_parent",
        "parent_external_id",
    )
    # Patch can retain a parent; finalization must recheck the merged graph.
    retained = """EXISTS (SELECT 1 FROM products p WHERE p.project_id=s.project_id
        AND p.source_id=:source AND p.external_id=s.normalized->>'parent_external_id'
AND p.status='active')"""
    # Project-local temporary graph supplies real statistics and indexes. A
    # correlated anti-join against a recursive CTE can otherwise be quadratic.
    await session.execute(
        text(
            """CREATE TEMP TABLE catalog_validation_graph ON COMMIT DROP AS
        SELECT s.external_id, s.normalized->>'parent_external_id' parent_external_id,
          (:patch AND """
            + retained
            + """ AND NOT EXISTS (
            SELECT 1 FROM catalog_import_staging t WHERE t.project_id=s.project_id
            AND t.import_id=s.import_id AND t.external_id=s.normalized->>'parent_external_id'
          )) retained_root
        FROM catalog_import_staging s WHERE s.project_id=:project AND s.import_id=:import
          AND s.status='valid' AND s.external_id IS NOT NULL"""
        ),
        {
            "project": record.project_id,
            "import": record.id,
            "source": record.source_id,
            "patch": record.mode == "patch",
        },
    )
    await session.execute(text("CREATE UNIQUE INDEX ON catalog_validation_graph(external_id)"))
    await session.execute(text("CREATE INDEX ON catalog_validation_graph(parent_external_id)"))
    await session.execute(text("ANALYZE catalog_validation_graph"))
    await session.execute(
        text("""CREATE TEMP TABLE catalog_validation_reachable ON COMMIT DROP AS
        WITH RECURSIVE reachable AS (
          SELECT external_id, 0 depth FROM catalog_validation_graph
          WHERE parent_external_id IS NULL OR retained_root
          UNION ALL
          SELECT child.external_id, parent.depth+1 FROM catalog_validation_graph child
          JOIN reachable parent ON child.parent_external_id=parent.external_id WHERE parent.depth<64
        ) SELECT DISTINCT external_id FROM reachable""")
    )
    await session.execute(text("CREATE UNIQUE INDEX ON catalog_validation_reachable(external_id)"))
    await session.execute(text("ANALYZE catalog_validation_reachable"))
    await reject_rows(
        session,
        record.project_id,
        record.id,
        "NOT EXISTS (SELECT 1 FROM catalog_validation_reachable r "
        "WHERE r.external_id=s.external_id)",
        "invalid_parent_chain",
        "parent_external_id",
    )
