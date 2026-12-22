"""Cross-process search write/purge barrier without transactions over HTTP."""

import hashlib
from contextlib import asynccontextmanager

from sqlalchemy import text

from ai_seller_core.persistence.search_index import SearchIndexOperationError


def project_search_lock(project_id):
    return int.from_bytes(
        hashlib.sha256(("search-lifecycle:" + project_id).encode()).digest()[:8], "big", signed=True
    )


@asynccontextmanager
async def project_search_guard(
    session_factory, project_id, *, cleanup=False, document_cleanup=False
):
    # A session-level advisory lock survives commit; no MVCC transaction is kept
    # open while Meilisearch accepts the write or while external cleanup runs.
    async with session_factory() as session:
        engine = session.bind
    async with engine.connect() as connection:
        shared = "" if cleanup or document_cleanup else "_shared"
        locked = False
        acquisition_confirmed = False
        try:
            locked = await connection.scalar(
                text(f"SELECT pg_try_advisory_lock{shared}(:key)"),
                {"key": project_search_lock(project_id)},
            )
            acquisition_confirmed = True
            await connection.commit()
            if not locked:
                raise SearchIndexOperationError("Project search lifecycle is busy")
            status = await connection.scalar(
                text("SELECT status FROM projects WHERE id=:project"), {"project": project_id}
            )
            await connection.commit()
            allowed = (
                {"active", "archived"}
                if document_cleanup
                else {"archived" if cleanup else "active"}
            )
            if status not in allowed:
                raise SearchIndexOperationError("Project search lifecycle state changed")
            yield connection
        finally:
            if not acquisition_confirmed:
                # Cancellation may arrive after PostgreSQL acquired the lock but
                # before the driver returned its result. The ownership is unknown.
                await connection.invalidate()
            elif locked:
                try:
                    await connection.execute(
                        text(f"SELECT pg_advisory_unlock{shared}(:key)"),
                        {"key": project_search_lock(project_id)},
                    )
                    await connection.commit()
                except BaseException:
                    # Never return a connection with a leaked session lock to the pool.
                    await connection.invalidate()
                    raise
