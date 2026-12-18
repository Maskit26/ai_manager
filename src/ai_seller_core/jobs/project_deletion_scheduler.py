import asyncio
import logging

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
)

logger = logging.getLogger(__name__)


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
            confirmed = set()
            for project_id in candidates:
                try:
                    # No open SQL transaction while the external engine processes tasks.
                    await search_index.delete_project_documents(project_id)
                    confirmed.add(project_id)
                except SearchIndexCleanupError:
                    logger.warning("Search cleanup unconfirmed; project purge deferred")
            async with session.begin():
                purged_projects = await purge_due_project_deletions(
                    session,
                    ConfirmedProjectCleanup(confirmed),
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
