"""Exercise the actual backend adapter against temporary indexes on a real engine."""

from __future__ import annotations

import argparse
import asyncio
from pathlib import Path
from uuid import uuid4

from pydantic import SecretStr

from ai_seller_core.core.config import Settings
from ai_seller_core.persistence.meilisearch import (
    INDEX_ACTIONS,
    SEARCH_ACTIONS,
    MeilisearchIndex,
    search_index_lifespan,
)
from ai_seller_core.persistence.search_index import SearchIndexOperationError


async def verify(settings: Settings, *, master_key, restore=False, restart=False):
    suffix = uuid4().hex
    protected_indexes = (settings.meilisearch_index_products, settings.meilisearch_index_kb_chunks)
    settings = settings.model_copy(
        update={
            "meilisearch_index_products": f"test_products_{suffix}",
            "meilisearch_index_kb_chunks": f"test_knowledge_{suffix}",
            "meilisearch_search_api_key": None,
        }
    )
    keys = []
    async with search_index_lifespan(settings, admin_key=SecretStr(master_key)) as admin:
        try:
            await admin.provision()
            for role, actions in [
                ("read", SEARCH_ACTIONS),
                ("write", INDEX_ACTIONS),
            ]:
                key = await admin._request(
                    "POST",
                    "keys",
                    admin=True,
                    body={
                        "name": f"temporary-backend-check-{role}-{suffix}",
                        "actions": actions,
                        "indexes": [admin.products, admin.knowledge],
                        "expiresAt": None,
                    },
                )
                keys.append(key)
            index = MeilisearchIndex(
                admin.client,
                settings.model_copy(
                    update={
                        "meilisearch_search_api_key": SecretStr(keys[0]["key"]),
                        "meilisearch_api_key": SecretStr(keys[1]["key"]),
                    }
                ),
            )
            await index.check()
            denied = await admin.client.post(
                f"indexes/{index.knowledge}/documents",
                json=[],
                headers={"Authorization": f"Bearer {keys[0]['key']}"},
            )
            assert denied.status_code in {401, 403}
            denied = await admin.client.get(
                "indexes/unrelated-index/settings",
                headers={"Authorization": f"Bearer {keys[1]['key']}"},
            )
            assert denied.status_code in {401, 403}
            for project, generation, model, vector in [
                ("a", "one", "model-a", [1.0, 0.1]),
                ("b", "one", "model-a", [1.0, 0.1]),
                ("a", "two", "model-b", [0.1, 1.0, 0.2]),
                ("a", "three", "model-c", [1.0, 0.1]),
            ]:
                for domain_index in (admin.products, admin.knowledge):
                    await admin.provision_space(
                        index=domain_index, model_id=model, model_version=1, dimension=len(vector)
                    )
                await index.upsert_knowledge_documents(
                    project_id=project,
                    generation_id=generation,
                    model_id=model,
                    model_version=1,
                    documents=[
                        {
                            "id": "same-chunk-id",
                            "vector": vector,
                            "payload": {
                                "project_id": project,
                                "generation_id": generation,
                                "object_type": "kb_chunk",
                            },
                        }
                    ],
                )
                hits = await index.search_knowledge_documents(
                    project_id=project,
                    generation_id=generation,
                    vector=vector,
                    model_id=model,
                    model_version=1,
                    limit=5,
                )
                assert len(hits) == 1 and hits[0][0] == "same-chunk-id"
            for method, path, body in [
                ("PATCH", f"indexes/{index.products}/settings", {"searchableAttributes": ["name"]}),
                ("POST", "indexes", {"uid": "unrelated_index"}),
                ("GET", "keys", None),
            ]:
                for key in keys:
                    response = await admin.client.request(
                        method, path, json=body, headers={"Authorization": "Bearer " + key["key"]}
                    )
                    assert response.status_code in {401, 403}, (
                        "Runtime key has administrative privileges"
                    )
            await verify_durable(settings, index, admin)
            if restart:
                await restart_engine(admin)
                await index.check()
            if restore:
                await restore_snapshot(admin, master_key)
            from uuid import NAMESPACE_URL, uuid5

            from meilisearch_bootstrap import retire_legacy_keys, transport

            transport.BASE_URL = str(settings.meilisearch_url).rstrip("/")
            for role in ("search", "indexing"):
                legacy = await admin._request(
                    "POST",
                    "keys",
                    admin=True,
                    body={
                        "uid": str(
                            uuid5(
                                NAMESPACE_URL,
                                f"ai-manager:{[index.products, index.knowledge]}:{role}:v2",
                            )
                        ),
                        "name": f"AI manager {role}",
                        "actions": ["search", "settings.get", "settings.update"],
                        "indexes": [index.products, index.knowledge],
                        "expiresAt": None,
                    },
                )
                keys.append(legacy)
            retire_legacy_keys(
                master_key,
                [index.products, index.knowledge],
                temporary_only=True,
                protected_indexes=protected_indexes,
            )
            await index.check()
            await index.delete_knowledge_generation(project_id="a", generation_id="one")
            assert (
                await index.search_knowledge_documents(
                    project_id="a",
                    generation_id="one",
                    vector=[1.0, 0.1],
                    model_id="model-a",
                    model_version=1,
                    limit=5,
                )
                == []
            )
            assert (
                len(
                    await index.search_knowledge_documents(
                        project_id="b",
                        generation_id="one",
                        vector=[1.0, 0.1],
                        model_id="model-a",
                        model_version=1,
                        limit=5,
                    )
                )
                == 1
            )
            await index.delete_project_documents("a")
            assert (
                await index.search_knowledge_documents(
                    project_id="a",
                    generation_id="two",
                    vector=[0.1, 1.0, 0.2],
                    model_id="model-b",
                    model_version=1,
                    limit=5,
                )
                == []
            )
            assert (
                len(
                    await index.search_knowledge_documents(
                        project_id="b",
                        generation_id="one",
                        vector=[1.0, 0.1],
                        model_id="model-a",
                        model_version=1,
                        limit=5,
                    )
                )
                == 1
            )
            print("PASS: adapter, scoped IDs, tenants/generations, model spaces and cleanup")
        finally:
            for name in (admin.products, admin.knowledge):
                # Only UUID-qualified indexes owned by this check are ever deleted.
                try:
                    await admin._wait(
                        await admin._request("DELETE", f"indexes/{name}", admin=True), admin=True
                    )
                except Exception:
                    print(f"Temporary index cleanup failed: {name}")
                    raise
            for key in keys:
                response = await admin.client.delete(
                    f"keys/{key['uid']}",
                    headers={
                        "Authorization": ("Bearer " + master_key),
                    },
                )
                assert response.status_code in {204, 404}
            print("PASS: restricted key permissions; temporary indexes and keys removed")


async def verify_durable(settings, index, admin):
    import hashlib
    import json

    import httpx
    from alembic import command
    from alembic.config import Config
    from sqlalchemy import func, insert, select, text
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from ai_seller_core.persistence.catalog_pipeline_models import (
        CatalogGeneration,
        CatalogIndexOperation,
    )
    from ai_seller_core.persistence.meilisearch import scoped_document_id
    from ai_seller_core.persistence.models import Account, Project
    from ai_seller_core.persistence.search_index import SearchTaskPendingError

    schema = "test_meili_" + uuid4().hex
    engine = create_async_engine(
        settings.database_url.get_secret_value(),
        connect_args={
            "timeout": 10,
            "command_timeout": 45,
            "server_settings": {"search_path": schema},
        },
    )
    factory = async_sessionmaker(engine, expire_on_commit=False)
    root = Path(__file__).resolve().parents[1]
    config = Config(str(root / "alembic.ini"))
    config.set_main_option("script_location", str(root / "migrations"))

    def upgrade(connection):
        config.attributes["connection"] = connection
        command.upgrade(config, "head")

    try:
        async with engine.begin() as connection:
            await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
            await connection.run_sync(upgrade)
        project, generation = str(uuid4()), str(uuid4())
        async with factory() as db, db.begin():
            account = str(uuid4())
            await db.execute(insert(Account).values(id=account, status="active"))
            await db.execute(
                insert(Project).values(
                    id=project,
                    account_id=account,
                    locale="ru",
                    timezone="UTC",
                    settings={},
                    status="active",
                )
            )
            db.add(
                CatalogGeneration(
                    id=generation, project_id=project, target_revision=1, status="building"
                )
            )
        spaces = await admin._request(
            "GET", f"indexes/{index.products}/settings/embedders", admin=True
        )

        async def operation(number, invalid=False):
            object_id = f"product-{number}"
            doc = {
                "id": scoped_document_id(project, generation, object_id),
                "product_id": object_id,
                "project_id": project,
                "generation_id": generation,
                "object_type": "product",
                "name": "Samsung phone",
                "sku": "SM001",
                "sku_normalized": "sm001",
                "active": True,
                "price": 10.5,
                "currency": "RUB",
                "category": "phones",
                "in_stock": True,
                "_vectors": {name: None for name in spaces},
            }
            if invalid:
                doc["_vectors"][next(iter(spaces))] = [1.0]
            body = [doc]
            digest = hashlib.sha256(
                json.dumps(
                    body, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
                ).encode()
            ).hexdigest()
            async with factory() as db, db.begin():
                row = CatalogIndexOperation(
                    project_id=project,
                    generation_id=generation,
                    operation_key=f"test-{number}",
                    kind="upsert",
                    source_revision=1,
                    index_name=index.products,
                    request_hash=digest,
                    payload={"documents": body},
                    status="pending",
                )
                db.add(row)
                await db.flush()
                return row.id

        async def done(adapter, oid):
            for _ in range(100):
                state = await adapter.poll_catalog_operation(
                    factory, project_id=project, operation_id=oid
                )
                if state in {"succeeded", "failed", "ambiguous"}:
                    return state
                await asyncio.sleep(0.1)
            raise AssertionError("Durable operation did not complete")

        oid = await operation(1)
        uid = await index.submit_catalog_operation(factory, project_id=project, operation_id=oid)
        assert isinstance(uid, int)
        async with factory() as db:
            saved = await db.get(CatalogIndexOperation, oid)
            assert saved.task_uid == uid and saved.status == "enqueued"
        short = MeilisearchIndex(
            index.client,
            index.settings.model_copy(update={"meilisearch_task_timeout_seconds": 1e-12}),
        )
        try:
            await short.wait_task(uid, index_uid=index.products)
        except SearchTaskPendingError as error:
            assert error.task_uid == uid
        else:
            raise AssertionError("Timeout lost receipt")

        async def no_transaction(_request):
            assert engine.sync_engine.pool.checkedout() == 0, (
                "HTTP executed with an open SQL transaction"
            )

        async with httpx.AsyncClient(
            base_url=str(settings.meilisearch_url), event_hooks={"request": [no_transaction]}
        ) as fresh:
            resumed = MeilisearchIndex(fresh, index.settings)
            assert await done(resumed, oid) == "succeeded"
            assert (
                await resumed.submit_catalog_operation(
                    factory, project_id=project, operation_id=oid
                )
                == uid
            )
        async with factory() as db:
            saved = await db.get(CatalogIndexOperation, oid)
            assert saved.attempts == 1 and saved.completed_at
        bad = await operation(2, invalid=True)
        await index.submit_catalog_operation(factory, project_id=project, operation_id=bad)
        assert await done(index, bad) == "failed"
        # Lose the HTTP receipt after the real engine accepted a real write.
        lost = await operation(3)
        injected = [False]

        async def lose_receipt(response):
            if (
                response.request.method == "POST"
                and response.request.url.path.endswith("/documents")
                and not injected[0]
            ):
                injected[0] = True
                raise httpx.ReadTimeout("Injected receipt loss", request=response.request)

        async with httpx.AsyncClient(
            base_url=str(settings.meilisearch_url), event_hooks={"response": [lose_receipt]}
        ) as flaky:
            uncertain = MeilisearchIndex(flaky, index.settings)
            assert (
                await uncertain.submit_catalog_operation(
                    factory, project_id=project, operation_id=lost
                )
                is None
            )
            count = uncertain.metrics["requests"]
            assert (
                await uncertain.submit_catalog_operation(
                    factory, project_id=project, operation_id=lost
                )
                is None
            )
            assert uncertain.metrics["requests"] == count
        async with factory() as db:
            saved = await db.get(CatalogIndexOperation, lost)
            assert saved.status == "ambiguous" and saved.task_uid is None
        missing = await operation(4)
        async with factory() as db, db.begin():
            record = await db.get(CatalogIndexOperation, missing)
            record.status = "enqueued"
            record.task_uid = 4294967295
        assert (
            await index.poll_catalog_operation(factory, project_id=project, operation_id=missing)
            == "ambiguous"
        )
        async with factory() as db:
            record = await db.get(CatalogIndexOperation, missing)
            assert record.task_uid == 4294967295 and record.error_code == "task_receipt_missing"
        # A concurrent observer cannot erase the original sender's late valid receipt.
        concurrent = await operation(5)
        accepted, release = asyncio.Event(), asyncio.Event()

        async def hold_receipt(response):
            if response.request.method == "POST" and response.request.url.path.endswith(
                "/documents"
            ):
                accepted.set()
                await release.wait()

        async with httpx.AsyncClient(
            base_url=str(settings.meilisearch_url), event_hooks={"response": [hold_receipt]}
        ) as slow:
            sender = MeilisearchIndex(slow, index.settings)
            task = asyncio.create_task(
                sender.submit_catalog_operation(
                    factory, project_id=project, operation_id=concurrent
                )
            )
            await asyncio.wait_for(accepted.wait(), 10)
            assert (
                await index.submit_catalog_operation(
                    factory, project_id=project, operation_id=concurrent
                )
                is None
            )
            release.set()
            received = await task
            assert isinstance(received, int)
        assert await done(index, concurrent) == "succeeded"
        try:
            await index.poll_catalog_operation(factory, project_id=str(uuid4()), operation_id=oid)
        except SearchIndexOperationError:
            pass
        else:
            raise AssertionError("Foreign project accessed operation")
        # An unregistered model space is rejected before constructing a paid provider.
        from ai_seller_core.jobs.knowledge_reindex import build_knowledge_reindex_handler
        from ai_seller_core.jobs.repository import enqueue_job
        from ai_seller_core.jobs.worker import Worker
        from ai_seller_core.persistence.billing_models import UsageRecord
        from ai_seller_core.persistence.models import (
            KbDocument,
            KnowledgeGeneration,
            LlmModel,
            ProjectKnowledgeSettings,
        )

        kgid = str(uuid4())
        async with factory() as db, db.begin():
            db.add(
                LlmModel(
                    model_id="not-provisioned",
                    version=1,
                    name="Test",
                    is_active=True,
                    input_price_per_1k=0,
                    output_price_per_1k=0,
                    capabilities={"embeddings": True, "context_window_tokens": 100},
                    provider_metadata={},
                )
            )
            await db.flush()
            db.add(
                ProjectKnowledgeSettings(
                    project_id=project,
                    revision=1,
                    embedding_model_id="not-provisioned",
                    embedding_model_version=1,
                )
            )
            db.add(
                KnowledgeGeneration(
                    id=kgid,
                    project_id=project,
                    model_id="not-provisioned",
                    model_version=1,
                    status="building",
                    total_chunks=1,
                    indexed_chunks=0,
                )
            )
            db.add(
                KbDocument(
                    project_id=project,
                    source_key="test",
                    filename="test.txt",
                    title="Test",
                    content="Knowledge source",
                    version=1,
                    status="active",
                )
            )
            await enqueue_job(
                db,
                project_id=project,
                queue="knowledge_reindex",
                kind="reindex_knowledge",
                payload={"generation_id": kgid, "requested_by": str(uuid4())},
                idempotency_key="unregistered-space",
                correlation_id=kgid,
            )

        def no_paid_provider(_model):
            raise AssertionError("Paid provider must not be constructed before space validation")

        worker = Worker(
            queue="knowledge_reindex",
            settings=settings,
            session_factory=factory,
            handlers={
                "reindex_knowledge": build_knowledge_reindex_handler(
                    session_factory=factory,
                    embedding_provider_factory=no_paid_provider,
                    search_index=index,
                )
            },
        )
        job = await worker._claim()
        assert job is not None
        await worker._execute(job)
        async with factory() as db:
            generation_row = await db.get(KnowledgeGeneration, kgid)
            assert (
                generation_row.status == "failed"
                and generation_row.error_code == "embedding_space_unavailable"
            )
            assert await db.scalar(select(func.count()).select_from(UsageRecord)) == 0
        print("PASS: unregistered space blocked before paid provider/billing", flush=True)
        # Keyword filters/sorting are configured, yet the response exposes IDs only.
        result = await index._request(
            "POST",
            f"indexes/{index.products}/search",
            search=True,
            body={
                "q": "Samsung",
                "filter": (
                    f'project_id = "{project}" AND generation_id = "{generation}" '
                    'AND active = true AND currency = "RUB" AND price <= 11'
                ),
                "sort": ["price:asc"],
                "limit": 5,
            },
        )
        assert result["hits"] and all(hit["project_id"] == project for hit in result["hits"])
        assert all("price" not in hit and "name" not in hit for hit in result["hits"])
        print(
            "PASS: real PostgreSQL ledger, receipt recovery, task failure/timeout, "
            "ambiguous write and no open SQL over HTTP",
            flush=True,
        )
    finally:
        async with engine.begin() as connection:
            await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
        await engine.dispose()


async def restart_engine(admin):
    import subprocess

    subprocess.run(["systemctl", "restart", "meilisearch.service"], check=True, timeout=60)
    for _ in range(100):
        try:
            version = await admin._request("GET", "version", admin=True)
            if version.get("pkgVersion") == "1.60.1":
                break
        except SearchIndexOperationError:
            pass
        await asyncio.sleep(0.2)
    else:
        raise AssertionError("Engine did not recover after restart")
    print("PASS: server service restart, persisted indexes and settings", flush=True)


async def restore_snapshot(admin, master_key):
    import os
    import shutil
    import socket
    import subprocess
    import tempfile

    import httpx

    receipt = await admin._request("POST", "snapshots", admin=True)
    await admin._wait(receipt, admin=True)
    source = Path("/var/lib/meilisearch/snapshots/data.ms.snapshot")
    assert source.is_file() and source.stat().st_size > 0
    before = await admin._request("GET", f"indexes/{admin.knowledge}/stats", admin=True)
    with tempfile.TemporaryDirectory(prefix="ai-meili-restore-") as name:
        folder = Path(name)
        folder.chmod(0o700)
        snapshot = folder / "check.snapshot"
        shutil.copyfile(source, snapshot)
        snapshot.chmod(0o600)
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        env = {
            "PATH": os.environ.get("PATH", ""),
            "MEILI_MASTER_KEY": master_key,
            "MEILI_NO_ANALYTICS": "true",
            "MEILI_ENV": "production",
            "MEILI_HTTP_ADDR": f"127.0.0.1:{port}",
            "MEILI_DB_PATH": str(folder / "data.ms"),
            "MEILI_MAX_INDEXING_MEMORY": "67108864",
            "MEILI_MAX_INDEXING_THREADS": "1",
        }
        with (folder / "restore.log").open("wb") as log:
            process = subprocess.Popen(
                ["/opt/meilisearch/1.60.1/meilisearch", "--import-snapshot", str(snapshot)],
                cwd=folder,
                env=env,
                stdout=log,
                stderr=log,
            )
            try:
                async with httpx.AsyncClient(
                    base_url=f"http://127.0.0.1:{port}",
                    headers={"Authorization": "Bearer " + master_key},
                    timeout=3,
                ) as restored:
                    for _ in range(150):
                        assert process.poll() is None, "Snapshot import process failed"
                        try:
                            response = await restored.get(f"/indexes/{admin.knowledge}/stats")
                            if response.status_code == 200:
                                break
                        except httpx.HTTPError:
                            pass
                        await asyncio.sleep(0.2)
                    else:
                        raise AssertionError("Snapshot recovery timed out")
                    assert response.json()["numberOfDocuments"] == before["numberOfDocuments"]
                    profile = (await restored.get(f"/indexes/{admin.products}/settings")).json()
                    assert (
                        "price" in profile["filterableAttributes"]
                        and "sku" in profile["typoTolerance"]["disableOnAttributes"]
                    )
            finally:
                process.terminate()
                try:
                    process.wait(timeout=15)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=10)
    print(
        "PASS: fresh engine restored from a real server snapshot; "
        "private recovery directory removed",
        flush=True,
    )


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--master-key-file", type=Path, required=True)
    parser.add_argument("--backend-env-file", type=Path, default=Path(".env"))
    parser.add_argument("--restore-snapshot", action="store_true")
    parser.add_argument("--restart-service", action="store_true")
    args = parser.parse_args()
    key = args.master_key_file.read_text(encoding="utf-8").strip()
    if "MEILI_MASTER_KEY=" in key:
        key = next(
            line.partition("=")[2]
            for line in key.splitlines()
            if line.startswith("MEILI_MASTER_KEY=")
        )
    settings = Settings(_env_file=args.backend_env_file)
    asyncio.run(
        verify(
            settings, master_key=key, restore=args.restore_snapshot, restart=args.restart_service
        )
    )


if __name__ == "__main__":
    main()
