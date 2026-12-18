"""Atomic publication of validated staging and revisioned search intents."""

from datetime import UTC, datetime
from uuid import uuid4

from sqlalchemy import select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.jobs.context import job_execution, require_job_lease
from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence import catalog_upload_service as uploads
from ai_seller_core.persistence.access_policy import ProjectPermission
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.catalog_models import CatalogImport, CatalogSource
from ai_seller_core.persistence.catalog_pipeline_models import CatalogSettings
from ai_seller_core.persistence.entitlements_service import EntitlementAccessError, check_access
from ai_seller_core.persistence.models import BackgroundJob, Project


class CatalogImportFinalizationError(uploads.CatalogUploadError, ValueError):
    def __init__(self, code):
        super().__init__(409, code)


# Column/type declarations are server constants, never interpolated request data.
FIELDS = {
    "sku": "text",
    "name": "text",
    "description": "text",
    "brand": "text",
    "url": "text",
    "images": "jsonb",
    "category": "text",
    "unit": "text",
    "min_order_quantity": "numeric(18,4)",
    "package_multiple": "numeric(18,4)",
    "price": "numeric(18,4)",
    "old_price": "numeric(18,4)",
    "currency": "text",
    "stock": "numeric(18,4)",
    "in_stock": "boolean",
    "price_valid_until": "timestamptz",
    "stock_valid_until": "timestamptz",
}
SEARCH_FIELDS = ("external_id", "sku", "name", "description", "brand", "category", "attributes")


def effective_rows_sql():
    fields = []
    for key, typ in FIELDS.items():
        value = f"s.normalized->'{key}'" if typ == "jsonb" else f"(s.normalized->>'{key}')::{typ}"
        expr = f"CASE WHEN s.present_fields ? '{key}' THEN {value} ELSE p.{key} END"
        if key == "images":
            expr = f"coalesce({expr},'[]'::jsonb)"
        fields.append(f"{expr} AS {key}")
    return (
        """CREATE TEMP TABLE catalog_finalize_rows ON COMMIT DROP AS
    SELECT coalesce(p.id,gen_random_uuid()::text)::varchar(36) id,
      p.id IS NULL is_new, p.search_text_hash old_hash, p.status old_status,
      s.external_id, s.present_fields,
      p.parent_product_id,
      s.normalized->>'parent_external_id' requested_parent,
      jsonb_strip_nulls(coalesce(p.attributes,'{}'::jsonb) ||
        coalesce(s.normalized->'attributes','{}'::jsonb)) attributes,
    """
        + ",".join(fields)
        + """
    FROM catalog_import_staging s LEFT JOIN products p
      ON p.project_id=s.project_id AND p.source_id=:source AND p.external_id=s.external_id
    WHERE s.project_id=:project AND s.import_id=:import AND s.status='valid'
    """
    )


async def finalization_preflight(session, record):
    source, settings, revision = await uploads.selected_source(session, record.project_id)
    if (
        source is None
        or source.id != record.source_id
        or revision != record.mapping_snapshot.get("source_revision")
    ):
        raise CatalogImportFinalizationError("source_revision_conflict")
    if settings is None:
        settings = CatalogSettings(
            project_id=record.project_id, source_id=source.id, source_revision=revision
        )
        session.add(settings)
        await session.flush()
    if record.statistics.get("base_catalog_revision") != settings.catalog_revision:
        raise CatalogImportFinalizationError("catalog_revision_conflict")
    if (
        not record.statistics.get("validation_run")
        or not record.source_read_complete
        or record.structural_error
    ):
        raise CatalogImportFinalizationError("import_not_validated")
    counts = dict(
        (
            await session.execute(
                text("""SELECT status,count(*) FROM catalog_import_staging
        WHERE project_id=:project AND import_id=:import GROUP BY status"""),
                {"project": record.project_id, "import": record.id},
            )
        ).all()
    )
    total = sum(counts.values())
    if counts.get("pending") or total != record.total_rows or record.processed_rows != total:
        raise CatalogImportFinalizationError("staging_incomplete")
    errors = await session.scalar(
        text("""SELECT count(*) FROM catalog_import_errors
        WHERE project_id=:project AND import_id=:import"""),
        {"project": record.project_id, "import": record.id},
    )
    if record.mode == "snapshot" and (
        errors or counts.get("rejected") or not record.deactivation_safe
    ):
        raise CatalogImportFinalizationError("snapshot_incomplete")
    if record.mode == "snapshot" and not counts.get("valid") and not record.confirm_empty_snapshot:
        raise CatalogImportFinalizationError("empty_snapshot_confirmation_required")
    return source, settings, counts, errors


async def request_catalog_finalization(session, project_id, import_id, expected):
    record = await uploads.get_import(session, project_id, import_id, lock=True)
    uploads.match_revision(record, expected)
    if record.status != "validated":
        previous = (
            await session.get(BackgroundJob, record.statistics.get("finalization_job_id"))
            if record.statistics.get("finalization_job_id")
            else None
        )
        if record.status != "pending" or previous is None or previous.status != "failed":
            raise CatalogImportFinalizationError("import_not_validated")
    await finalization_preflight(session, record)
    project = await session.get(Project, project_id)
    await check_access(
        session, account_id=project.account_id, project_id=project_id, action="catalog_import"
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
        raise CatalogImportFinalizationError("import_in_progress")
    token = uuid4().hex
    job = await enqueue_job(
        session,
        project_id=project_id,
        queue="catalog_import",
        kind="catalog_import_finalize",
        payload={"import_id": import_id, "request": token},
        idempotency_key=f"catalog-finalize:{import_id}:{token}",
        correlation_id=str(uuid4()),
    )
    record.status = "pending"
    record.revision += 1
    record.statistics = {
        **record.statistics,
        "stage": "finalization",
        "finalization_request": token,
        "finalization_job_id": job.id,
        "finalization_error": None,
    }
    return {"operation_id": job.id}


async def apply_staged_catalog(session, record, project):
    """Caller holds project then import locks, and commits products and outbox together."""
    source, settings, counts, errors = await finalization_preflight(session, record)
    entitlement = await check_access(
        session, account_id=project.account_id, project_id=project.id, action="catalog_import"
    )
    params = {"project": project.id, "import": record.id, "source": source.id}
    await session.execute(text(effective_rows_sql()), params)
    await session.execute(text("CREATE UNIQUE INDEX ON catalog_finalize_rows(external_id)"))
    await session.execute(text("ANALYZE catalog_finalize_rows"))
    # Resolve all parent identifiers only after new product UUIDs have been allocated.
    await session.execute(
        text("""UPDATE catalog_finalize_rows r SET parent_product_id=
      coalesce((SELECT p.id FROM catalog_finalize_rows p WHERE p.external_id=r.requested_parent),
        (SELECT p.id FROM products p WHERE p.project_id=:project AND p.source_id=:source
           AND p.status='active' AND p.external_id=r.requested_parent))
      WHERE r.present_fields ? 'parent_external_id' """),
        params,
    )
    if await session.scalar(
        text("""SELECT EXISTS(SELECT 1 FROM catalog_finalize_rows
       WHERE requested_parent IS NOT NULL AND parent_product_id IS NULL)""")
    ):
        raise CatalogImportFinalizationError("invalid_parent_graph")
    await session.execute(
        text("""CREATE TEMP TABLE catalog_finalize_graph ON COMMIT DROP AS
       SELECT id,parent_product_id FROM catalog_finalize_rows
       UNION ALL SELECT p.id,p.parent_product_id FROM products p
       WHERE :patch AND p.project_id=:project AND p.source_id=:source AND p.status='active'
         AND NOT EXISTS(SELECT 1 FROM catalog_finalize_rows r WHERE r.id=p.id)"""),
        params | {"patch": record.mode == "patch"},
    )
    await session.execute(text("CREATE UNIQUE INDEX ON catalog_finalize_graph(id)"))
    await session.execute(text("CREATE INDEX ON catalog_finalize_graph(parent_product_id)"))
    await session.execute(text("ANALYZE catalog_finalize_graph"))
    if await session.scalar(
        text("""WITH RECURSIVE reachable AS (
        SELECT id,0 depth FROM catalog_finalize_graph WHERE parent_product_id IS NULL
        UNION ALL SELECT c.id,p.depth+1 FROM catalog_finalize_graph c JOIN reachable p
          ON c.parent_product_id=p.id WHERE p.depth<64)
        SELECT EXISTS(SELECT 1 FROM catalog_finalize_graph g
           WHERE NOT EXISTS(SELECT 1 FROM reachable r WHERE r.id=g.id))""")
    ):
        raise CatalogImportFinalizationError("invalid_parent_graph")
    new_count = await session.scalar(
        text("SELECT count(*) FROM catalog_finalize_rows WHERE is_new")
    )
    stored_count = await session.scalar(
        text("SELECT count(*) FROM products WHERE project_id=:project"), params
    )
    limit = entitlement.limits.get("max_products_per_project")
    if limit is not None and stored_count + new_count > limit:
        raise CatalogImportFinalizationError("product_quota_exceeded")
    hash_expr = (
        "encode(sha256(convert_to(jsonb_build_array('catalog-text-v1',"
        + ",".join(SEARCH_FIELDS)
        + ")::text,'UTF8')),'hex')"
    )
    await session.execute(
        text("ALTER TABLE catalog_finalize_rows ADD COLUMN search_text_hash varchar(64)")
    )
    await session.execute(text("UPDATE catalog_finalize_rows SET search_text_hash=" + hash_expr))
    columns = list(FIELDS) + ["parent_product_id", "attributes"]
    same = " AND ".join(f"r.{f} IS NOT DISTINCT FROM p.{f}" for f in columns)
    changed_count = await session.scalar(
        text(f"""SELECT count(*) FROM catalog_finalize_rows r
      JOIN products p ON p.project_id=:project AND p.id=r.id
      WHERE NOT ({same}) OR p.status<>'active' """),
        params,
    )
    text_changes = await session.scalar(
        text("""SELECT count(*) FROM catalog_finalize_rows
      WHERE search_text_hash IS DISTINCT FROM old_hash""")
    )
    now = datetime.now(UTC)
    # The version covers stored confirmations as well as business values; unchanged counts
    # describe business values, not whether a new source confirmation was recorded.
    names = (
        ["id", "project_id", "source_id", "external_id"]
        + columns
        + [
            "status",
            "last_seen_import_id",
            "version",
            "search_text_hash",
            "price_confirmed_at",
            "price_source_as_of",
            "price_import_id",
            "stock_confirmed_at",
            "stock_source_as_of",
            "stock_import_id",
        ]
    )
    price_touch = "(r.present_fields ? 'price')"
    stock_touch = (
        "(r.present_fields ? 'stock' OR (r.stock IS NULL AND r.present_fields ? 'in_stock'))"
    )
    values = (
        ["r.id", ":project", ":source", "r.external_id"]
        + [f"r.{f}" for f in columns]
        + [
            "'active'",
            ":import",
            "coalesce(p.version,0)+1",
            "r.search_text_hash",
            f"CASE WHEN {price_touch} THEN :now ELSE p.price_confirmed_at END",
            f"CASE WHEN {price_touch} THEN :asof ELSE p.price_source_as_of END",
            f"CASE WHEN {price_touch} THEN :import ELSE p.price_import_id END",
            f"CASE WHEN {stock_touch} THEN :now ELSE p.stock_confirmed_at END",
            f"CASE WHEN {stock_touch} THEN :asof ELSE p.stock_source_as_of END",
            f"CASE WHEN {stock_touch} THEN :import ELSE p.stock_import_id END",
        ]
    )
    updates = ",".join(
        f"{f}=excluded.{f}"
        for f in names
        if f not in {"id", "project_id", "source_id", "external_id"}
    )
    await session.execute(text("SET CONSTRAINTS fk_products_parent_project DEFERRED"))
    await session.execute(
        text(
            "INSERT INTO products ("
            + ",".join(names)
            + ") SELECT "
            + ",".join(values)
            + """ FROM catalog_finalize_rows r LEFT JOIN products p
          ON p.project_id=:project AND p.id=r.id WHERE true
        ON CONFLICT ON CONSTRAINT uq_products_source_external DO UPDATE SET """
            + updates
            + ",updated_at=now()"
        ),
        params | {"now": now, "asof": record.source_as_of},
    )
    deactivated = 0
    if record.mode == "snapshot":
        result = await session.execute(
            text("""UPDATE products p SET status='inactive',version=version+1,updated_at=now()
          WHERE p.project_id=:project AND p.source_id=:source AND p.status='active'
          AND NOT EXISTS(SELECT 1 FROM catalog_finalize_rows r WHERE r.id=p.id)"""),
            params,
        )
        deactivated = result.rowcount
    await session.execute(
        update(CatalogSource)
        .where(CatalogSource.project_id == project.id, CatalogSource.id != source.id)
        .values(is_authoritative=False, status="inactive")
    )
    await session.flush()
    source.is_authoritative = True
    source.status = "active"
    settings.source_id = source.id
    settings.catalog_revision += 1
    settings.revision += 1
    revision = settings.catalog_revision
    # Durable full-source reconcile intent: a newer revision subsumes every older one.
    # No remote call/paid embedding is allowed in the publication transaction.
    sync = await enqueue_job(
        session,
        project_id=project.id,
        queue="catalog_sync",
        kind="catalog_sync_revision",
        payload={
            "import_id": record.id,
            "source_id": source.id,
            "catalog_revision": revision,
            "reconcile_scope": "project",
            "search_text_changes": text_changes,
            "text_preparation_version": 1,
        },
        idempotency_key=f"catalog-sync:{revision}",
        correlation_id=str(uuid4()),
    )
    record.status = "completed_with_errors" if errors else "completed"
    record.completed_at = now
    record.revision += 1
    valid = counts.get("valid", 0)
    record.statistics = {
        **record.statistics,
        "stage": "completed",
        "finalization_ready": False,
        "finalization_error": None,
        "catalog_revision": revision,
        "created": new_count,
        "updated": changed_count,
        "unchanged": valid - new_count - changed_count,
        "deactivated": deactivated,
        "indexing": {
            "status": "pending",
            "generation_id": settings.active_generation_id,
            "operation_id": sync.id,
            "catalog_revision": revision,
        },
    }
    await session.flush()
    return uploads.import_read(record)


async def lock_catalog_sync_revision(session, *, project_id, operation_id):
    """Short SQL fence for catalog intent selection, never held over remote submission.

    Reconcile the whole current source, not a stale change list. A stale revision must never
    start a new generation. Its isolated scope protects subsequent writes and task ordering.
    """
    project = await session.scalar(
        select(Project).where(Project.id == project_id).with_for_update(key_share=True)
    )
    job = await session.scalar(
        select(BackgroundJob).where(
            BackgroundJob.project_id == project_id, BackgroundJob.id == operation_id
        )
    )
    settings = await session.scalar(
        select(CatalogSettings).where(CatalogSettings.project_id == project_id)
    )
    # Selecting a future source must not invalidate synchronization of the still
    # published catalog. Only a successful publication changes the authoritative source.
    published_source = await session.scalar(
        select(CatalogSource.id).where(
            CatalogSource.project_id == project_id,
            CatalogSource.is_authoritative.is_(True),
            CatalogSource.status == "active",
        )
    )
    if (
        project is None
        or project.status != "active"
        or job is None
        or settings is None
        or job.queue != "catalog_sync"
        or job.kind != "catalog_sync_revision"
        or job.payload.get("project_id") != project_id
        or job.payload.get("catalog_revision") != settings.catalog_revision
        or job.payload.get("source_id") != published_source
    ):
        return None
    return job


async def finalize_catalog_import(
    session: AsyncSession, *, principal, project_id, import_id, products=None
):
    """Authorized direct entrypoint; arbitrary caller rows are no longer a publication path."""
    if session.in_transaction():
        raise RuntimeError(
            "finalize_catalog_import requires a session without an active transaction"
        )
    async with session.begin():
        await require_project_access(
            session, principal, project_id, permission=ProjectPermission.MANAGE
        )
        project = await session.scalar(
            select(Project).where(Project.id == project_id).with_for_update(key_share=True)
        )
        record = await uploads.get_import(session, project_id, import_id, lock=True)
        if project is None or project.status != "active":
            raise CatalogImportFinalizationError("project_not_active")
        if products is not None or record.status != "validated":
            raise CatalogImportFinalizationError("validated_staging_required")
        return await apply_staged_catalog(session, record, project)


def build_catalog_finalization_handler(*, session_factory, settings):
    async def finalize(payload):
        from sqlalchemy.exc import DBAPIError

        context = job_execution.get()
        if context is None:
            raise RuntimeError("Catalog finalization requires a trusted worker context")
        project_id, import_id = payload["project_id"], payload["import_id"]
        try:
            async with session_factory() as session, session.begin():
                await session.execute(
                    text("SELECT set_config('statement_timeout',:timeout,true)"),
                    {"timeout": str(settings.catalog_parse_timeout_seconds * 1000)},
                )
                project = await session.scalar(
                    select(Project).where(Project.id == project_id).with_for_update(key_share=True)
                )
                record = await uploads.get_import(session, project_id, import_id, lock=True)
                if (
                    record.status != "pending"
                    or record.statistics.get("finalization_request") != payload.get("request")
                    or record.statistics.get("finalization_job_id") != context.id
                ):
                    return
                if project is None or project.status != "active":
                    raise CatalogImportFinalizationError("project_not_active")
                await require_job_lease(session, project_id=project_id, context=context, lock=False)
                await apply_staged_catalog(session, record, project)
                # Heartbeats can renew while SQL runs. The last fence is locked until commit.
                await require_job_lease(session, project_id=project_id, context=context)
        except (CatalogImportFinalizationError, EntitlementAccessError) as exc:
            async with session_factory() as session, session.begin():
                await session.scalar(
                    select(Project).where(Project.id == project_id).with_for_update(key_share=True)
                )
                record = await uploads.get_import(session, project_id, import_id, lock=True)
                if (
                    record.status == "pending"
                    and record.statistics.get("finalization_request") == payload.get("request")
                    and record.statistics.get("finalization_job_id") == context.id
                ):
                    await require_job_lease(session, project_id=project_id, context=context)
                    record.status = "validated"
                    record.revision += 1
                    record.statistics = {
                        **record.statistics,
                        "stage": "validated",
                        "finalization_error": exc.code,
                        "finalization_ready": False,
                    }
        except DBAPIError as exc:
            state = getattr(exc.orig, "sqlstate", None) or "unknown"
            raise RuntimeError(
                f"Catalog finalization database operation failed ({state})"
            ) from None

    return finalize


async def request_catalog_reindex(session, *, principal, project_id, expected_revision):
    from ai_seller_core.persistence.catalog_pipeline_models import CatalogGeneration
    from ai_seller_core.persistence.dialog_settings_service import (
        DialogSettingsRevisionConflictError,
    )
    from ai_seller_core.persistence.knowledge_settings_service import (
        get_active_knowledge_settings,
        require_embedding_model,
    )

    await require_project_access(
        session, principal, project_id, permission=ProjectPermission.MANAGE
    )
    project = await session.scalar(
        select(Project).where(Project.id == project_id).with_for_update(key_share=True)
    )
    if project.status != "active":
        raise uploads.CatalogUploadError(409, "project_not_active")
    current = await get_active_knowledge_settings(session, project_id=project_id)
    revision = current.revision if current else 0
    if revision != expected_revision:
        raise DialogSettingsRevisionConflictError(revision)
    model = (
        (
            await require_embedding_model(
                session, current.embedding_model_id, current.embedding_model_version
            )
        )
        if current is not None and current.embedding_model_id is not None
        else None
    )
    await check_access(
        session, account_id=project.account_id, action="catalog_import", project_id=project_id
    )
    if await session.scalar(
        select(CatalogGeneration.id)
        .where(CatalogGeneration.project_id == project_id, CatalogGeneration.status == "building")
        .limit(1)
    ):
        raise uploads.CatalogUploadError(409, "catalog_generation_already_building")
    source = await session.scalar(
        select(CatalogSource).where(
            CatalogSource.project_id == project_id,
            CatalogSource.is_authoritative.is_(True),
            CatalogSource.status == "active",
        )
    )
    if source is None:
        raise uploads.CatalogUploadError(422, "catalog_products_required")
    count = await session.scalar(
        text("""SELECT count(*) FROM products WHERE project_id=:project
        AND source_id=:source AND status='active'"""),
        {"project": project_id, "source": source.id},
    )
    if not count:
        raise uploads.CatalogUploadError(422, "catalog_products_required")
    settings = await session.scalar(
        select(CatalogSettings).where(CatalogSettings.project_id == project_id)
    )
    if settings is None:
        settings = CatalogSettings(
            project_id=project_id, source_id=source.id, source_revision=source.revision
        )
        session.add(settings)
    generation = CatalogGeneration(
        project_id=project_id,
        model_id=model.model_id if model else None,
        model_version=model.version if model else None,
        target_revision=settings.catalog_revision or 1,
        total_products=count,
        indexed_products=0,
        status="building",
    )
    session.add(generation)
    await session.flush()
    job = await enqueue_job(
        session,
        project_id=project_id,
        queue="catalog_reindex",
        kind="reindex_catalog",
        payload={
            "generation_id": generation.id,
            "requested_by": principal.user_id,
            "source_id": source.id,
            "embedding_settings_revision": revision,
        },
        idempotency_key=f"catalog-reindex:{generation.id}",
        correlation_id=generation.id,
    )
    generation.executor_job_id = job.id
    return catalog_reindex_read(generation, job)


def catalog_reindex_read(generation, job):
    return {
        "search_checked_at": generation.search_checked_at.isoformat()
        if generation.search_checked_at
        else None,
        "search_integrity_status": generation.search_integrity_status or "unknown",
        "search_integrity_error": generation.search_integrity_error,
        "id": generation.id,
        "job_id": job.id,
        "model_id": generation.model_id,
        "model_version": generation.model_version,
        "status": generation.status,
        "dimension": generation.dimension,
        "target_revision": generation.target_revision,
        "total_products": generation.total_products,
        "indexed_products": generation.indexed_products,
        "cancel_requested": generation.cancel_requested,
        "error_code": generation.error_code,
        "created_at": generation.created_at.isoformat(),
        "completed_at": generation.completed_at.isoformat() if generation.completed_at else None,
        "job_status": job.status,
        "execution_available": True,
    }
