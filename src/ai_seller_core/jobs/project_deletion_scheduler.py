import asyncio
import logging
from pathlib import Path

from ai_seller_core.catalog.upload_storage import LocalCatalogStorage, UploadStorageError
from ai_seller_core.core.config import get_settings
from ai_seller_core.persistence.base import SessionFactory, database_lifespan
from ai_seller_core.persistence.billing_service import reconcile_expired_reservations
from ai_seller_core.persistence.idempotency_service import (
    purge_expired_idempotency_records,
)
from ai_seller_core.persistence.meilisearch import search_index_lifespan
from ai_seller_core.persistence.project_deletion import (
    projects_due_for_search_cleanup,
    purge_due_project_deletions,
)
from ai_seller_core.persistence.retention import (
    purge_expired_activity,
    purge_expired_test_sessions,
)
from ai_seller_core.persistence.search_index import (
    ConfirmedProjectCleanup,
    SearchIndexCleanupError,
    SearchIndexOperationError,
)
from ai_seller_core.persistence.search_lifecycle import project_search_guard

logger = logging.getLogger(__name__)


async def cleanup_project_uploads(settings, project_id):
    await LocalCatalogStorage(Path(settings.catalog_upload_storage_root)).delete_project(project_id)


async def run_once() -> tuple[int, tuple[int, int, int]]:
    settings = get_settings()
    if settings.project_deletion_retention_days is None:
        raise RuntimeError(
            "PROJECT_DELETION_RETENTION_DAYS must be configured before running cleanup"
        )
    if settings.activity_retention_days is None:
        raise RuntimeError("ACTIVITY_RETENTION_DAYS must be configured before running cleanup")
    if settings.meilisearch_url is None:
        raise RuntimeError("Meilisearch must be configured before project cleanup")
    async with database_lifespan(settings), search_index_lifespan(settings) as search_index:
        return await run_maintenance(SessionFactory, settings, search_index)


async def run_maintenance(session_factory, settings, search_index):
    """Shared maintenance inside the existing background process and DB lifespan."""
    if settings.project_deletion_retention_days is None or settings.activity_retention_days is None:
        raise RuntimeError("Retention periods must be configured before running cleanup")
    purged_projects = 0
    async with session_factory() as session:
        if search_index is not None:
            async with session.begin():
                candidates = await projects_due_for_search_cleanup(session)
            for project_id in candidates:
                try:
                    async with project_search_guard(session_factory, project_id, cleanup=True):
                        # Recheck after the barrier; external I/O keeps no SQL transaction open.
                        async with session.begin():
                            if project_id not in await projects_due_for_search_cleanup(session):
                                continue
                        confirm_writes = getattr(search_index, "confirm_project_writes", None)
                        if confirm_writes is not None:
                            await confirm_writes(session_factory, project_id)
                        await search_index.delete_project_documents(project_id)
                        await cleanup_project_uploads(settings, project_id)
                        async with session.begin():
                            purged_projects += await purge_due_project_deletions(
                                session,
                                ConfirmedProjectCleanup({project_id}),
                                project_ids={project_id},
                            )
                except (
                    SearchIndexCleanupError,
                    SearchIndexOperationError,
                    UploadStorageError,
                    OSError,
                ) as error:
                    logger.warning(
                        "Search cleanup unconfirmed; project purge deferred",
                        extra={"project_id": project_id, "error_code": type(error).__name__},
                    )
        # Billing/temporary-data maintenance does not require a working search engine.
        async with session.begin():
            expired_reservations = await reconcile_expired_reservations(session)
            expired_activity = await purge_expired_activity(session)
            expired_test_sessions = await purge_expired_test_sessions(session)
            expired_idempotency = await purge_expired_idempotency_records(session)
            logger.info("Expired API idempotency records purged: %s", expired_idempotency)
    logger.info(
        "Project deletion maintenance completed",
        extra={
            "projects_purged": purged_projects,
            "domain_events_deleted": expired_activity[0],
            "audit_entries_deleted": expired_activity[1],
            "catalog_import_errors_deleted": expired_activity[2],
            "test_sessions_deleted": expired_test_sessions,
            "provider_reservations_timed_out": expired_reservations,
        },
    )
    return purged_projects, expired_activity


def main() -> None:
    logging.basicConfig(level=logging.INFO)
    asyncio.run(run_once())


if __name__ == "__main__":
    main()
