"""Cross-process erasure and reconciliation against isolated real server resources."""

import asyncio
import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from pydantic import SecretStr
from sqlalchemy import insert, select, text, update
from sqlalchemy.ext.asyncio import AsyncConnection, async_sessionmaker, create_async_engine

from ai_seller_core.catalog.schemas import ProductFilters
from ai_seller_core.core.config import Settings
from ai_seller_core.dialog.knowledge_search import build_knowledge_search_executor
from ai_seller_core.dialog.runtime import ToolCall
from ai_seller_core.jobs.project_deletion_scheduler import run_maintenance as purge
from ai_seller_core.jobs.search_reconciliation import run_maintenance as reconcile
from ai_seller_core.persistence.base import Base
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogGeneration,
    CatalogSettings,
    KnowledgeIndexOperation,
)
from ai_seller_core.persistence.catalog_search import search_products
from ai_seller_core.persistence.catalog_upload_service import CatalogUploadError
from ai_seller_core.persistence.meilisearch import (
    INDEX_ACTIONS,
    SEARCH_ACTIONS,
    SearchTask,
    scoped_document_id,
    search_index_lifespan,
)
from ai_seller_core.persistence.models import (
    Account,
    CatalogSource,
    KbChunk,
    KbDocument,
    KnowledgeGeneration,
    LlmModel,
    Product,
    Project,
    ProjectDeletionRequest,
    ProjectKnowledgeSettings,
)
from ai_seller_core.persistence.project_deletion import archive_project, restore_project
from ai_seller_core.persistence.search_index import SearchIndexOperationError
from ai_seller_core.persistence.search_lifecycle import project_search_guard, project_search_lock


def test_search_lifecycle_live(tmp_path, monkeypatch):
    credentials = os.environ.get("MEILISEARCH_TEST_MASTER_KEY_FILE")
    if not credentials:
        pytest.skip("Real Meilisearch administration is required")
    raw = Path(credentials).read_text()
    master = next(
        line.split("=", 1)[1].strip().strip("\"'")
        for line in raw.splitlines()
        if line.startswith("MEILI_MASTER_KEY=")
    )

    async def verify():
        suffix = uuid4().hex
        schema = "test_search_lifecycle_" + suffix
        cfg = Settings().model_copy(
            update={
                "catalog_upload_storage_root": str(tmp_path / "private"),
                "meilisearch_index_products": "test_products_" + suffix,
                "meilisearch_index_kb_chunks": "test_knowledge_" + suffix,
                "project_deletion_retention_days": 30,
                "activity_retention_days": 30,
            }
        )
        monkeypatch.setattr("ai_seller_core.persistence.project_deletion.get_settings", lambda: cfg)
        monkeypatch.setattr("ai_seller_core.persistence.retention.get_settings", lambda: cfg)
        engine = create_async_engine(
            cfg.database_url.get_secret_value(),
            connect_args={
                "timeout": 10,
                "command_timeout": 45,
                "server_settings": {"search_path": schema},
            },
        )
        factory = async_sessionmaker(engine, expire_on_commit=False)
        root = Path(__file__).resolve().parents[1]
        migration = Config(str(root / "alembic.ini"))
        migration.set_main_option("script_location", str(root / "migrations"))

        def upgrade(connection):
            migration.attributes["connection"] = connection
            command.upgrade(migration, "head")
            command.downgrade(migration, "20270107_catalog_search")
            command.upgrade(migration, "head")

        account, project, other = (str(uuid4()) for _ in range(3))
        sources = {p: str(uuid4()) for p in (project, other)}
        products = {p: str(uuid4()) for p in (project, other)}
        catalogs = {p: [str(uuid4()), str(uuid4())] for p in (project, other)}
        knowledge = {p: [str(uuid4()), str(uuid4())] for p in (project, other)}
        documents = {p: str(uuid4()) for p in (project, other)}
        keys = []
        try:
            async with engine.begin() as conn:
                await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
                await conn.run_sync(upgrade)
            async with factory() as db, db.begin():
                await db.execute(insert(Account).values(id=account, status="active"))
                await db.execute(
                    insert(Project),
                    [
                        {
                            "id": p,
                            "account_id": account,
                            "locale": "ru",
                            "timezone": "UTC",
                            "settings": {},
                            "status": "active",
                        }
                        for p in (project, other)
                    ],
                )
                await db.execute(
                    insert(LlmModel).values(
                        model_id="lifecycle-embed",
                        version=1,
                        name="Lifecycle",
                        is_active=True,
                        input_price_per_1k=1,
                        output_price_per_1k=0,
                        capabilities={"embeddings": True, "context_window_tokens": 8192},
                        provider_metadata={},
                    )
                )
                for p in (project, other):
                    await db.execute(
                        insert(CatalogSource).values(
                            id=sources[p],
                            project_id=p,
                            kind="csv",
                            mapping={},
                            status="active",
                            is_authoritative=True,
                        )
                    )
                    for i in range(2):
                        await db.execute(
                            insert(CatalogGeneration).values(
                                id=catalogs[p][i],
                                project_id=p,
                                target_revision=1,
                                status="active" if i == 0 else "retired",
                                total_products=1,
                                indexed_products=1,
                            )
                        )
                        await db.execute(
                            insert(KnowledgeGeneration).values(
                                id=knowledge[p][i],
                                project_id=p,
                                model_id="lifecycle-embed",
                                model_version=1,
                                dimension=2,
                                status="active" if i == 0 else "retired",
                                total_chunks=1,
                                indexed_chunks=1,
                            )
                        )
                    await db.execute(
                        insert(CatalogSettings).values(
                            project_id=p, source_id=sources[p], active_generation_id=catalogs[p][0]
                        )
                    )
                    await db.execute(
                        insert(ProjectKnowledgeSettings).values(
                            project_id=p,
                            revision=1,
                            embedding_model_id="lifecycle-embed",
                            embedding_model_version=1,
                            active_generation_id=knowledge[p][0],
                            created_by="lifecycle",
                        )
                    )
                    await db.execute(
                        insert(Product).values(
                            id=products[p],
                            project_id=p,
                            source_id=sources[p],
                            external_id="one",
                            name="Product",
                            status="active",
                            attributes={},
                        )
                    )
                    await db.execute(
                        insert(KbDocument).values(
                            id=documents[p],
                            project_id=p,
                            source_key="one",
                            filename="one.txt",
                            status="active",
                            content="A fact",
                        )
                    )
                    for i in range(2):
                        await db.execute(
                            insert(KbChunk).values(
                                project_id=p,
                                document_id=documents[p],
                                generation_id=knowledge[p][i],
                                chunk_index=0,
                                content="A fact",
                                vector_id=str(uuid4()),
                            )
                        )
            async with search_index_lifespan(cfg, admin_key=SecretStr(master)) as admin:
                try:
                    await admin.provision()
                    await admin.provision_space(
                        index=admin.knowledge,
                        model_id="lifecycle-embed",
                        model_version=1,
                        dimension=2,
                    )
                    for role, actions in (("read", SEARCH_ACTIONS), ("write", INDEX_ACTIONS)):
                        key = await admin._request(
                            "POST",
                            "keys",
                            body={
                                "name": "temporary-lifecycle-" + role + suffix,
                                "actions": actions,
                                "indexes": [admin.products, admin.knowledge],
                                "expiresAt": None,
                            },
                            admin=True,
                        )
                        keys.append(key)
                    runtime = cfg.model_copy(
                        update={
                            "meilisearch_search_api_key": SecretStr(keys[0]["key"]),
                            "meilisearch_api_key": SecretStr(keys[1]["key"]),
                        }
                    )
                    async with search_index_lifespan(runtime) as index:
                        for p in (project, other):
                            for i in range(2):
                                doc = {
                                    "id": scoped_document_id(p, catalogs[p][i], products[p]),
                                    "project_id": p,
                                    "generation_id": catalogs[p][i],
                                    "object_type": "product",
                                    "product_id": products[p],
                                    "name": "Product",
                                    "active": True,
                                }
                                await admin._wait(
                                    await admin._request(
                                        "POST",
                                        f"indexes/{admin.products}/documents",
                                        body=[doc],
                                        admin=True,
                                    ),
                                    admin=True,
                                )
                                await index.upsert_knowledge_documents(
                                    project_id=p,
                                    generation_id=knowledge[p][i],
                                    model_id="lifecycle-embed",
                                    model_version=1,
                                    session_factory=factory,
                                    operation_id="seed:" + knowledge[p][i],
                                    documents=[
                                        {
                                            "id": "chunk",
                                            "vector": [1.0, 0.1],
                                            "payload": {
                                                "project_id": p,
                                                "generation_id": knowledge[p][i],
                                                "chunk_id": "chunk",
                                                "object_type": "kb_chunk",
                                            },
                                        }
                                    ],
                                )
                        assert await reconcile(factory, index) == 4
                        async with factory() as db:
                            assert (
                                await db.get(CatalogGeneration, catalogs[project][0])
                            ).search_integrity_status == "ok"
                            assert (
                                await db.get(KnowledgeGeneration, knowledge[project][0])
                            ).search_integrity_status == "ok"
                            receipt = await db.scalar(
                                select(KnowledgeIndexOperation)
                                .where(KnowledgeIndexOperation.project_id == project)
                                .limit(1)
                            )
                            receipt_id, uid = receipt.id, receipt.task_uid
                            assert receipt.status == "succeeded" and uid is not None
                        # Detect a lost scoped copy without embedding charges or pointer changes.
                        await index._delete(
                            index.products,
                            "project_id = "
                            + json.dumps(project)
                            + " AND generation_id = "
                            + json.dumps(catalogs[project][0]),
                        )
                        await index._delete(
                            index.knowledge,
                            "project_id = "
                            + json.dumps(project)
                            + " AND generation_id = "
                            + json.dumps(knowledge[project][0]),
                        )
                        later = datetime.now(UTC) + timedelta(hours=2)
                        await reconcile(factory, index, now=later)
                        async with factory() as db:
                            assert (
                                await db.get(CatalogGeneration, catalogs[project][0])
                            ).search_integrity_status == "mismatch"
                            assert (
                                await db.get(CatalogGeneration, catalogs[other][0])
                            ).search_integrity_status == "ok"
                        with pytest.raises(CatalogUploadError) as unavailable:
                            await search_products(
                                factory, index, project, "Product", ProductFilters()
                            )
                        assert unavailable.value.code == "catalog_index_unhealthy"

                        def no_provider(model_id):
                            raise AssertionError("Unhealthy KB must not charge an embedding")

                        tools = build_knowledge_search_executor(
                            session_factory=factory,
                            embedding_provider_factory=no_provider,
                            search_index=index,
                        )
                        result = await tools.execute(
                            project_id=project,
                            session_id="probe",
                            allowed_names=["knowledge.search"],
                            call=ToolCall(
                                "knowledge.search", {"query": "fact", "top_k": 1}, "probe"
                            ),
                        )
                        assert result["outcome"] == "unavailable" and not result["chunks"]
                        # An in-flight writer prevents cleanup; its connection is idle over I/O.
                        private = Path(cfg.catalog_upload_storage_root)
                        for p in (project, other):
                            binary = private / p.replace("-", "") / uuid4().hex / "assembled"
                            binary.parent.mkdir(parents=True)
                            binary.write_bytes(b"orphaned price file")
                        async with project_search_guard(factory, project) as conn:
                            assert not conn.in_transaction()
                            async with factory() as db, db.begin():
                                await archive_project(
                                    db,
                                    project,
                                    requested_at=datetime.now(UTC) - timedelta(days=31),
                                    system_actor="test",
                                )
                            old = datetime.now(UTC) - timedelta(days=32)
                            async with factory() as db, db.begin():
                                for table in Base.metadata.sorted_tables:
                                    if "project_id" not in table.c and table.name != "projects":
                                        continue
                                    dates = {
                                        name: old
                                        for name in ("created_at", "updated_at", "last_activity_at")
                                        if name in table.c
                                    }
                                    if dates:
                                        scope = (
                                            table.c.id
                                            if table.name == "projects"
                                            else table.c.project_id
                                        )
                                        await db.execute(
                                            update(table).where(scope == project).values(**dates)
                                        )
                            assert (await purge(factory, cfg, index))[0] == 0
                        # Unknown submission keeps SQL data and the request pending.
                        async with factory() as db, db.begin():
                            await db.execute(
                                update(KnowledgeIndexOperation)
                                .where(KnowledgeIndexOperation.id == receipt_id)
                                .values(status="ambiguous", task_uid=None)
                            )
                        assert (await purge(factory, cfg, index))[0] == 0
                        async with factory() as db:
                            assert await db.get(Project, project) is not None
                            assert (
                                await db.get(ProjectDeletionRequest, project)
                            ).status == "pending"
                        # A pending task defers erasure without cancelling other tenants' tasks.
                        async with factory() as db, db.begin():
                            await db.execute(
                                update(KnowledgeIndexOperation)
                                .where(KnowledgeIndexOperation.id == receipt_id)
                                .values(status="enqueued", task_uid=uid)
                            )
                        poll = index.poll_task

                        async def pending(task_uid, **kwargs):
                            actual = await poll(task_uid, **kwargs)
                            return (
                                SearchTask(actual.uid, "processing", actual.index_uid)
                                if task_uid == uid
                                else actual
                            )

                        index.poll_task = pending
                        assert (await purge(factory, cfg, index))[0] == 0
                        index.poll_task = poll
                        # Exclusive cleanup blocks restore and removes both domains/all generations.
                        async with project_search_guard(factory, project, cleanup=True):
                            async with factory() as db, db.begin():
                                assert not await restore_project(db, project)
                        assert (await purge(factory, cfg, index))[0] == 1
                        assert not (private / project.replace("-", "")).exists()
                        assert (private / other.replace("-", "")).exists()
                        async with factory() as db:
                            assert await db.get(Project, project) is None
                            assert (
                                await db.get(ProjectDeletionRequest, project)
                            ).status == "completed"
                            assert await db.get(Project, other) is not None
                        for i in range(2):
                            assert (
                                await index.scoped_document_count(
                                    project_id=project, generation_id=catalogs[project][i]
                                )
                                == 0
                            )
                            assert (
                                await index.scoped_document_count(
                                    project_id=other, generation_id=catalogs[other][i]
                                )
                                == 1
                            )
                            assert (
                                await index.scoped_document_count(
                                    project_id=project,
                                    generation_id=knowledge[project][i],
                                    knowledge=True,
                                )
                                == 0
                            )
                            assert (
                                await index.scoped_document_count(
                                    project_id=other,
                                    generation_id=knowledge[other][i],
                                    knowledge=True,
                                )
                                == 1
                            )
                        with pytest.raises(SearchIndexOperationError):
                            await index.submit_catalog_operation(
                                factory, project_id=project, operation_id=str(uuid4())
                            )
                        with pytest.raises(SearchIndexOperationError):
                            async with project_search_guard(factory, project):
                                raise AssertionError("Deleted project passed a write fence")
                        entered = asyncio.Event()

                        async def cancelled_writer():
                            async with project_search_guard(factory, other):
                                entered.set()
                                await asyncio.Event().wait()

                        task = asyncio.create_task(cancelled_writer())
                        await entered.wait()
                        task.cancel()
                        with pytest.raises(asyncio.CancelledError):
                            await task
                        async with engine.connect() as conn:
                            key = project_search_lock(other)
                            assert await conn.scalar(
                                text("SELECT pg_try_advisory_lock(:key)"), {"key": key}
                            )
                            await conn.execute(
                                text("SELECT pg_advisory_unlock(:key)"), {"key": key}
                            )
                        # The server may acquire a lock before cancellation hides its receipt.
                        acquired = asyncio.Event()
                        original_scalar = AsyncConnection.scalar

                        async def paused_scalar(connection, statement, *args, **kwargs):
                            value = await original_scalar(connection, statement, *args, **kwargs)
                            if "pg_try_advisory_lock_shared" in str(statement):
                                acquired.set()
                                await asyncio.Event().wait()
                            return value

                        with monkeypatch.context() as patch:
                            patch.setattr(AsyncConnection, "scalar", paused_scalar)
                            task = asyncio.create_task(cancelled_writer())
                            await acquired.wait()
                            task.cancel()
                            with pytest.raises(asyncio.CancelledError):
                                await task
                        async with engine.connect() as conn:
                            assert await conn.scalar(
                                text("SELECT pg_try_advisory_lock(:key)"), {"key": key}
                            )
                            await conn.execute(
                                text("SELECT pg_advisory_unlock(:key)"), {"key": key}
                            )
                        print(
                            "PASS: live search lifecycle, unknown/pending tasks, all-generation "
                            "purge, isolation, cancellation, reconciliation"
                        )
                finally:
                    for name in (admin.products, admin.knowledge):
                        await admin._wait(
                            await admin._request("DELETE", f"indexes/{name}", admin=True),
                            admin=True,
                        )
                    for key in keys:
                        response = await admin.client.delete(
                            "keys/" + key["uid"], headers={"Authorization": "Bearer " + master}
                        )
                        assert response.status_code in {204, 404}
        finally:
            async with engine.begin() as conn:
                await conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await engine.dispose()

    asyncio.run(verify())
