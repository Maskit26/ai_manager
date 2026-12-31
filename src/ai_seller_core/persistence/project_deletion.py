import logging
from datetime import UTC, datetime, timedelta

from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.core.config import get_settings
from ai_seller_core.persistence.models import AuditLog, Project, ProjectDeletionRequest
from ai_seller_core.persistence.search_index import (
    ProjectSearchCleanup,
    SearchIndexCleanupError,
)

logger = logging.getLogger(__name__)
PROJECT_PURGE_RETAINED_TABLES = frozenset({"usage_records"})


class ProjectNotFoundError(LookupError):
    pass


async def archive_project(
    session: AsyncSession,
    project_id: str,
    *,
    requested_at: datetime | None = None,
    actor_id: str | None = None,
    system_actor: str | None = None,
) -> ProjectDeletionRequest:
    requested_at = requested_at or datetime.now(UTC)
    project = await session.scalar(
        select(Project).where(Project.id == project_id).with_for_update()
    )
    if project is None:
        raise ProjectNotFoundError(f"Project {project_id!r} does not exist")

    request = await session.get(ProjectDeletionRequest, project_id)
    if request is not None and request.status == "pending":
        return request

    previous_status = project.status
    project.status = "archived"
    if request is None:
        request = ProjectDeletionRequest(
            project_id=project_id,
            previous_status=previous_status,
            status="pending",
            requested_at=requested_at,
        )
        session.add(request)
    else:
        request.previous_status = previous_status
        request.status = "pending"
        request.requested_at = requested_at
        request.completed_at = None
    session.add(
        AuditLog(
            account_id=project.account_id,
            project_id=project_id,
            actor_id=actor_id,
            system_actor=system_actor,
            action="project.deletion_requested",
            entity_type="project",
            entity_id=project_id,
            diff={"from_status": previous_status, "to_status": "archived"},
            created_at=requested_at,
        )
    )
    return request


async def restore_project(
    session: AsyncSession,
    project_id: str,
    *,
    now: datetime | None = None,
    actor_id: str | None = None,
    system_actor: str | None = None,
) -> bool:
    now = now or datetime.now(UTC)
    from ai_seller_core.persistence.search_lifecycle import project_search_lock

    if not await session.scalar(
        text("SELECT pg_try_advisory_xact_lock(:key)"), {"key": project_search_lock(project_id)}
    ):
        return False
    retention_days = get_settings().project_deletion_retention_days
    project = await session.scalar(
        select(Project).where(Project.id == project_id).with_for_update()
    )
    request = await session.get(ProjectDeletionRequest, project_id)
    if (
        project is None
        or request is None
        or request.status != "pending"
        or project.status != "archived"
        or (
            retention_days is not None
            and request.requested_at + timedelta(days=retention_days) <= now
        )
    ):
        return False
    previous_status = project.status
    project.status = request.previous_status
    request.status = "cancelled"
    request.completed_at = now
    session.add(
        AuditLog(
            account_id=project.account_id,
            project_id=project_id,
            actor_id=actor_id,
            system_actor=system_actor,
            action="project.restored",
            entity_type="project",
            entity_id=project_id,
            diff={"from_status": previous_status, "to_status": project.status},
            created_at=now,
        )
    )
    return True


async def purge_due_project_deletions(
    session: AsyncSession,
    search_index: ProjectSearchCleanup | None,
    *,
    now: datetime | None = None,
    project_ids: set[str] | None = None,
) -> int:
    now = now or datetime.now(UTC)
    retention_days = get_settings().project_deletion_retention_days
    if retention_days is None:
        raise RuntimeError(
            "PROJECT_DELETION_RETENTION_DAYS must be configured before project purge"
        )
    cutoff = now - timedelta(days=retention_days)
    requests = (
        await session.scalars(
            select(ProjectDeletionRequest)
            .where(
                ProjectDeletionRequest.status == "pending",
                ProjectDeletionRequest.requested_at <= cutoff,
                *(
                    [ProjectDeletionRequest.project_id.in_(project_ids)]
                    if project_ids is not None
                    else []
                ),
            )
            .order_by(ProjectDeletionRequest.requested_at)
            .with_for_update(skip_locked=True)
        )
    ).all()

    purged = 0
    for request in requests:
        completed = False
        try:
            async with session.begin_nested():
                project_status = await session.scalar(
                    select(Project.status).where(Project.id == request.project_id).with_for_update()
                )
                if project_status is not None and project_status != "archived":
                    raise RuntimeError("A pending project deletion requires an archived project")
                if not await _retention_elapsed(session, request.project_id, cutoff):
                    continue
                if search_index is None and getattr(get_settings(), "meilisearch_url", None):
                    raise SearchIndexCleanupError("Configured search index cleanup is required")
                if search_index is not None:
                    await search_index.delete_project_documents(request.project_id)
                await _delete_project_rows(session, request.project_id)
                request.status = "completed"
                request.completed_at = now
                completed = True
        except (SearchIndexCleanupError, SQLAlchemyError, RuntimeError):
            logger.exception(
                "Project deletion purge failed; request remains pending: %s",
                request.project_id,
            )
            continue
        if completed:
            purged += 1
    return purged


async def projects_due_for_search_cleanup(
    session: AsyncSession,
    *,
    now: datetime | None = None,
) -> list[str]:
    """Read candidates in a short transaction, before waiting for external deletion."""
    now = now or datetime.now(UTC)
    retention_days = get_settings().project_deletion_retention_days
    if retention_days is None:
        raise RuntimeError("Project deletion retention is required")
    cutoff = now - timedelta(days=retention_days)
    candidates = (
        await session.scalars(
            select(ProjectDeletionRequest.project_id)
            .join(Project, Project.id == ProjectDeletionRequest.project_id)
            .where(
                ProjectDeletionRequest.status == "pending",
                ProjectDeletionRequest.requested_at <= cutoff,
                Project.status == "archived",
            )
            .order_by(ProjectDeletionRequest.requested_at)
            .limit(100)
        )
    ).all()
    result = []
    for project_id in candidates:
        if await _retention_elapsed(session, project_id, cutoff):
            result.append(project_id)
    return result


async def _retention_elapsed(
    session: AsyncSession,
    project_id: str,
    cutoff: datetime,
) -> bool:
    activity_sources = (
        ("projects", "id", ("created_at", "updated_at")),
        ("agent_drafts", "project_id", ("updated_at",)),
        ("agent_release_runtime_projections", "project_id", ("created_at", "updated_at")),
        ("agent_test_sessions", "project_id", ("last_activity_at",)),
        ("agent_releases", "project_id", ("created_at",)),
        ("agent_slots", "project_id", ("updated_at",)),
        ("agents", "project_id", ("created_at", "updated_at")),
        ("audit_log", "project_id", ("created_at",)),
        ("background_jobs", "project_id", ("updated_at",)),
        ("catalog_import_errors", "project_id", ("created_at",)),
        ("catalog_imports", "project_id", ("updated_at",)),
        ("catalog_sources", "project_id", ("updated_at",)),
        ("catalog_settings", "project_id", ("updated_at",)),
        ("catalog_search_rate_limits", "project_id", ("window_started_at",)),
        ("catalog_generations", "project_id", ("updated_at",)),
        ("catalog_upload_sessions", "project_id", ("updated_at",)),
        ("catalog_upload_parts", "project_id", ("updated_at",)),
        ("catalog_import_staging", "project_id", ("updated_at",)),
        ("catalog_index_operations", "project_id", ("updated_at",)),
        ("knowledge_index_operations", "project_id", ("created_at",)),
        ("knowledge_document_deletions", "project_id", ("created_at", "completed_at")),
        ("catalog_embedding_cache", "project_id", ("updated_at",)),
        ("channels", "project_id", ("created_at", "updated_at")),
        ("chat_messages", "project_id", ("created_at",)),
        ("dialog_operator_assignments", "project_id", ("updated_at",)),
        ("dialog_operator_read_cursors", "project_id", ("updated_at",)),
        ("dialog_variables", "project_id", ("updated_at",)),
        ("customer_identities", "project_id", ("updated_at",)),
        ("customers", "project_id", ("updated_at",)),
        ("dialog_sessions", "project_id", ("updated_at", "last_activity_at")),
        ("domain_events", "project_id", ("occurred_at",)),
        ("dialog_operator_assignments", "project_id", ("updated_at",)),
        ("dialog_operator_read_cursors", "project_id", ("updated_at",)),
        ("escalations", "project_id", ("updated_at",)),
        ("inbox", "project_id", ("updated_at",)),
        ("kb_chunks", "project_id", ("created_at",)),
        ("kb_documents", "project_id", ("updated_at",)),
        ("lead_items", "project_id", ("created_at", "updated_at")),
        ("leads", "project_id", ("updated_at",)),
        ("llm_calls", "project_id", ("created_at",)),
        ("outbox", "project_id", ("updated_at",)),
        ("products", "project_id", ("updated_at",)),
        ("project_dialog_settings", "project_id", ("created_at",)),
        ("project_operators", "project_id", ("updated_at",)),
        ("project_knowledge_settings", "project_id", ("created_at",)),
        ("scenario_templates", "project_id", ("updated_at",)),
        ("scenario_template_installations", "project_id", ("installed_at",)),
        ("usage_records", "project_id", ("created_at",)),
        ("project_dialog_settings", "project_id", ("created_at",)),
        ("project_operators", "project_id", ("updated_at",)),
        ("project_knowledge_settings", "project_id", ("created_at",)),
        ("knowledge_generations", "project_id", ("created_at",)),
        ("scenario_templates", "project_id", ("updated_at",)),
        ("scenario_template_installations", "project_id", ("installed_at",)),
        ("tool_executions", "project_id", ("started_at", "completed_at")),
        ("usage_counters", "project_id", ("updated_at",)),
    )
    for table, scope_column, columns in activity_sources:
        recent_activity = " OR ".join(f'"{column}" >= :cutoff' for column in columns)
        has_recent_rows = await session.scalar(
            text(
                f'SELECT EXISTS (SELECT 1 FROM "{table}" '
                f'WHERE "{scope_column}" = :project_id AND ({recent_activity}))'
            ),
            {"project_id": project_id, "cutoff": cutoff},
        )
        if has_recent_rows:
            return False
    return True


async def _delete_project_rows(session: AsyncSession, project_id: str) -> None:
    # Delete dependent rows before their RESTRICT-referenced parents.
    delete_tables = (
        "domain_events",
        "audit_log",
        "llm_calls",
        "usage_counters",
        "tool_executions",
        "escalations",
        "dialog_operator_assignments",
        "dialog_operator_read_cursors",
        "outbox",
        "inbox",
        "scenario_template_installations",
        "project_operators",
        "project_dialog_settings",
        "project_knowledge_settings",
        "catalog_settings",
        "catalog_search_rate_limits",
        "catalog_index_operations",
        "knowledge_index_operations",
        "catalog_embedding_cache",
        "knowledge_embedding_cache",
        "knowledge_embedding_cache_sources",
        "knowledge_document_deletions",
        "lead_items",
        "leads",
        "customer_capacity_purchases",
        "lead_proposals",
        "customer_needs",
        "chat_messages",
        "dialog_variables",
        "customer_contact_collections",
        "customer_consent_versions",
        "dialog_sessions",
        "agent_test_sessions",
        "agent_release_runtime_projections",
        "scenario_templates",
    )
    params = {"project_id": project_id}
    # This transaction-local flag is honored only by the immutable-event trigger
    # for explicit project erasure. Regular application writes remain append-only.
    await session.execute(text("SET LOCAL app.project_purge_allowed = 'true'"))
    await session.execute(
        text("UPDATE customers SET active_collection_id = NULL WHERE project_id = :project_id"),
        params,
    )
    for table in delete_tables:
        await session.execute(
            text(f'DELETE FROM "{table}" WHERE project_id = :project_id'),
            params,
        )

    await session.execute(
        text("UPDATE agents SET active_release_id = NULL WHERE project_id = :project_id"),
        params,
    )
    for table in (
        "agent_drafts",
        "agent_releases",
        "agent_slots",
        "agents",
        "kb_chunks",
        "kb_documents",
        "knowledge_generations",
        "products",
        "catalog_import_errors",
        "catalog_import_staging",
        "catalog_upload_parts",
        "catalog_upload_sessions",
        "catalog_generations",
        "catalog_imports",
        "catalog_sources",
        "customer_identities",
        "customers",
        "channels",
        "background_jobs",
    ):
        await session.execute(
            text(f'DELETE FROM "{table}" WHERE project_id = :project_id'),
            params,
        )
    await _assert_no_project_rows(session, project_id)
    has_billing_usage = await session.scalar(
        text("SELECT EXISTS (SELECT 1 FROM usage_records WHERE project_id = :project_id)"),
        params,
    )
    if has_billing_usage:
        # Usage records are immutable billing facts with an RESTRICT FK to projects.
        # Keep a minimal archived project anchor after removing operational data.
        await session.execute(
            text("UPDATE projects SET settings = '{}'::jsonb WHERE id = :project_id"),
            params,
        )
    else:
        await session.execute(
            text("DELETE FROM projects WHERE id = :project_id"),
            params,
        )


async def _assert_no_project_rows(session: AsyncSession, project_id: str) -> None:
    tables = (
        await session.execute(
            text(
                "SELECT DISTINCT table_name FROM information_schema.columns "
                "WHERE table_schema = current_schema() AND column_name = 'project_id' "
                "AND table_name <> 'project_deletion_requests'"
            )
        )
    ).scalars()
    for table in tables:
        if table in PROJECT_PURGE_RETAINED_TABLES:
            continue
        quoted_table = '"' + table.replace('"', '""') + '"'
        remaining = await session.scalar(
            text(f"SELECT count(*) FROM {quoted_table} WHERE project_id = :project_id"),
            {"project_id": project_id},
        )
        if remaining:
            raise RuntimeError(f"Project cleanup left rows in {table}")
