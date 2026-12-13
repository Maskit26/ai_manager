import logging
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from typing import Protocol
from urllib.parse import quote

import httpx
from sqlalchemy import select, text
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.core.config import get_settings
from ai_seller_core.persistence.models import AuditLog, Project, ProjectDeletionRequest

logger = logging.getLogger(__name__)
PROJECT_VECTOR_OBJECT_TYPES: Sequence[str] = ("kb_chunk", "product")
PROJECT_PURGE_RETAINED_TABLES = frozenset({"usage_records"})


class ProjectNotFoundError(LookupError):
    pass


class ProjectVectorCleanupError(RuntimeError):
    pass


class ProjectVectorIndexError(RuntimeError):
    pass


class ProjectVectorStore(Protocol):
    async def delete_project_points(self, project_id: str) -> None: ...


class QdrantProjectVectorStore:
    def __init__(
        self,
        client: httpx.AsyncClient,
        *,
        qdrant_url: str,
        collection_name: str,
        api_key: str | None = None,
    ) -> None:
        self.client = client
        self.base_url = qdrant_url.rstrip("/")
        self.collection_name = quote(collection_name, safe="")
        self.headers = {"api-key": api_key} if api_key else {}

    async def delete_project_points(self, project_id: str) -> None:
        url = f"{self.base_url}/collections/{self.collection_name}/points/delete?wait=true"
        for object_type in PROJECT_VECTOR_OBJECT_TYPES:
            response = await self.client.post(
                url,
                headers=self.headers,
                json={
                    "filter": {
                        "must": [
                            {
                                "key": "project_id",
                                "match": {"value": project_id},
                            },
                            {
                                "key": "object_type",
                                "match": {"value": object_type},
                            },
                        ]
                    }
                },
            )
            try:
                response.raise_for_status()
            except httpx.HTTPError as error:
                raise ProjectVectorCleanupError("Qdrant rejected project point deletion") from error
            try:
                status = response.json()["result"]["status"]
            except (KeyError, TypeError, ValueError) as error:
                raise ProjectVectorCleanupError(
                    "Qdrant returned an invalid point deletion response"
                ) from error
            if status != "completed":
                raise ProjectVectorCleanupError("Qdrant did not confirm project point deletion")

    async def upsert_knowledge_points(
        self,
        *,
        project_id: str,
        generation_id: str,
        points: list[dict[str, object]],
    ) -> None:
        for point in points:
            payload = point.get("payload")
            if not isinstance(payload, dict) or (
                payload.get("project_id") != project_id
                or payload.get("generation_id") != generation_id
                or payload.get("object_type") != "kb_chunk"
            ):
                raise ValueError("Knowledge vector payload is outside the target generation")

        response = await self.client.put(
            f"{self.base_url}/collections/{self.collection_name}/points?wait=true",
            headers=self.headers,
            json={"points": points},
        )
        try:
            response.raise_for_status()
        except httpx.HTTPError as error:
            raise ProjectVectorIndexError("Qdrant rejected knowledge point upsert") from error
        try:
            status = response.json()["result"]["status"]
        except (KeyError, TypeError, ValueError) as error:
            raise ProjectVectorIndexError(
                "Qdrant returned an invalid point upsert response"
            ) from error
        if status != "completed":
            raise ProjectVectorIndexError("Qdrant did not confirm knowledge point upsert")

    async def delete_generation_points(
        self,
        *,
        project_id: str,
        generation_id: str,
    ) -> None:
        response = await self.client.post(
            f"{self.base_url}/collections/{self.collection_name}/points/delete?wait=true",
            headers=self.headers,
            json={
                "filter": {
                    "must": [
                        {"key": "project_id", "match": {"value": project_id}},
                        {"key": "generation_id", "match": {"value": generation_id}},
                        {"key": "object_type", "match": {"value": "kb_chunk"}},
                    ]
                }
            },
        )
        try:
            response.raise_for_status()
        except httpx.HTTPError as error:
            raise ProjectVectorCleanupError(
                "Qdrant rejected generation point deletion"
            ) from error
        try:
            status = response.json()["result"]["status"]
        except (KeyError, TypeError, ValueError) as error:
            raise ProjectVectorCleanupError(
                "Qdrant returned an invalid generation deletion response"
            ) from error
        if status != "completed":
            raise ProjectVectorCleanupError(
                "Qdrant did not confirm generation point deletion"
            )

    async def search_knowledge_points(
        self,
        *,
        project_id: str,
        generation_id: str,
        vector: list[float],
        limit: int,
    ) -> list[tuple[str, float]]:
        if not 1 <= limit <= 5 or not vector:
            raise ValueError("Knowledge search limit or vector is invalid")
        response = await self.client.post(
            f"{self.base_url}/collections/{self.collection_name}/points/search",
            headers=self.headers,
            json={
                "vector": vector,
                "limit": limit,
                "with_payload": False,
                "with_vector": False,
                "filter": {
                    "must": [
                        {"key": "project_id", "match": {"value": project_id}},
                        {"key": "generation_id", "match": {"value": generation_id}},
                        {"key": "object_type", "match": {"value": "kb_chunk"}},
                    ]
                },
            },
        )
        try:
            response.raise_for_status()
            points = response.json()["result"]
            return [
                (str(point["id"]), float(point["score"]))
                for point in points
                if isinstance(point, dict) and "id" in point and "score" in point
            ]
        except (httpx.HTTPError, KeyError, TypeError, ValueError) as error:
            raise ProjectVectorIndexError("Qdrant knowledge search failed") from error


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
    vector_store: ProjectVectorStore | None,
    *,
    now: datetime | None = None,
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
                if vector_store is None:
                    raise ProjectVectorCleanupError("Qdrant is not configured")
                await vector_store.delete_project_points(request.project_id)
                await _delete_project_rows(session, request.project_id)
                request.status = "completed"
                request.completed_at = now
                completed = True
        except (ProjectVectorCleanupError, SQLAlchemyError, RuntimeError):
            logger.exception(
                "Project deletion purge failed; request remains pending: %s",
                request.project_id,
            )
            continue
        if completed:
            purged += 1
    return purged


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
        "lead_items",
        "leads",
        "chat_messages",
        "dialog_variables",
        "dialog_sessions",
        "agent_test_sessions",
        "agent_release_runtime_projections",
        "scenario_templates",
    )
    params = {"project_id": project_id}
    # This transaction-local flag is honored only by the immutable-event trigger
    # for explicit project erasure. Regular application writes remain append-only.
    await session.execute(text("SET LOCAL app.project_purge_allowed = 'true'"))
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
