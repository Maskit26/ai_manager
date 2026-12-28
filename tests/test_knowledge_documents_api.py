"""Document intake against real PostgreSQL in a disposable schema and private disk."""

import asyncio
import hashlib
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import UUID, uuid4

from alembic import command
from alembic.config import Config
from fastapi import FastAPI, HTTPException
from fastapi.security import SecurityScopes
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.api.auth import get_current_principal
from ai_seller_core.api.error_handlers import register_exception_handlers
from ai_seller_core.api.v1.router import router
from ai_seller_core.core.config import Settings
from ai_seller_core.jobs.catalog_upload import build_catalog_upload_handlers
from ai_seller_core.jobs.worker import Worker
from ai_seller_core.persistence.access_policy import AccountRole, Principal, missing_scopes
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.catalog_models import KbDocument
from ai_seller_core.persistence.models import (
    Account,
    BackgroundJob,
    Project,
    Subscription,
    TariffPlan,
    User,
)


def test_document_intake_real_database(tmp_path, knowledge_file_factory):
    async def verify():
        cfg = Settings().model_copy(
            update={"catalog_upload_storage_root": str(tmp_path / "private")}
        )
        schema = "test_knowledge_upload_" + uuid4().hex
        engine = create_async_engine(
            cfg.database_url.get_secret_value(),
            connect_args={"server_settings": {"search_path": schema}},
        )
        factory = async_sessionmaker(engine, expire_on_commit=False)

        account, project, other_account, other, user, plan = [str(uuid4()) for _ in range(6)]
        try:
            async with engine.begin() as connection:
                await connection.execute(text(f'CREATE SCHEMA "{schema}"'))

                def upgrade(sync):
                    config = Config(str(Path(__file__).resolve().parents[1] / "alembic.ini"))
                    config.set_main_option(
                        "script_location", str(Path(__file__).resolve().parents[1] / "migrations")
                    )
                    config.attributes["connection"] = sync
                    command.upgrade(config, "head")

                await connection.run_sync(upgrade)
            now = datetime.now(UTC)
            features = {
                "knowledge_base_enabled": True,
                "llm_calls_enabled": True,
                "catalog_import_enabled": True,
                "multi_channel_enabled": False,
            }
            limits = {
                "max_projects": 10,
                "max_catalog_sources_per_project": 2,
                "max_products_per_project": 100,
                "max_kb_documents_per_project": 3,
            }
            async with factory() as db, db.begin():
                await db.execute(
                    insert(Account),
                    [
                        {"id": account, "status": "active"},
                        {"id": other_account, "status": "active"},
                    ],
                )
                await db.execute(insert(User).values(id=user))
                await db.execute(
                    insert(Project),
                    [
                        {
                            "id": project,
                            "account_id": account,
                            "locale": "ru",
                            "timezone": "UTC",
                            "settings": {},
                            "status": "active",
                        },
                        {
                            "id": other,
                            "account_id": other_account,
                            "locale": "ru",
                            "timezone": "UTC",
                            "settings": {},
                            "status": "active",
                        },
                    ],
                )
                await db.execute(
                    insert(TariffPlan).values(
                        id=plan,
                        code=plan,
                        version=1,
                        name="Knowledge test",
                        is_active=True,
                        included_agents=1,
                        max_agents=3,
                        features=features,
                        limits=limits,
                    )
                )
                await db.execute(
                    insert(Subscription).values(
                        account_id=account,
                        tariff_plan_id=plan,
                        status="active",
                        current_period_start=now - timedelta(days=1),
                        current_period_end=now + timedelta(days=30),
                        snapshot={
                            "schema_version": 1,
                            "features": features,
                            "limits": limits,
                            "included_agents": 1,
                            "max_agents": 3,
                        },
                    )
                )
            principal = Principal(
                user, account, AccountRole.OWNER, frozenset({"projects:read", "projects:write"})
            )
            app = FastAPI()
            app.state.settings = cfg
            register_exception_handlers(app)
            app.include_router(router)

            async def session_override():
                async with factory() as db:
                    yield db

            async def auth(scopes: SecurityScopes):
                if missing_scopes(principal, scopes.scopes):
                    raise HTTPException(403)
                return principal

            app.dependency_overrides[get_session] = session_override
            app.dependency_overrides[get_current_principal] = auth
            worker = Worker(
                queue="catalog_upload",
                settings=cfg,
                session_factory=factory,
                handlers=build_catalog_upload_handlers(session_factory=factory, settings=cfg),
            )
            worker_lock = asyncio.Lock()
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                base = f"/api/v1/projects/{project}/knowledge/documents"

                async def _upload(name="guide.txt", content=b"hello world", key="one", **kwargs):
                    uploads = f"/api/v1/projects/{project}/uploads"
                    created = await client.post(
                        uploads,
                        json={
                            "filename": name,
                            "size_bytes": len(content),
                            "sha256": hashlib.sha256(content).hexdigest(),
                            "content_type": "application/octet-stream",
                        },
                        headers={"If-Match": '"0"', "Idempotency-Key": "create:" + key},
                    )
                    if created.status_code != 201:
                        return created
                    state = created.json()
                    path = uploads + "/" + state["upload_id"]
                    state = (await client.get(path)).json()
                    if state["status"] == "uploading":
                        for number in range(1, state["total_parts"] + 1):
                            chunk = content[
                                (number - 1) * state["part_size"] : number * state["part_size"]
                            ]
                            part = await client.put(
                                path + f"/parts/{number}",
                                content=chunk,
                                headers={
                                    "Content-Type": "application/octet-stream",
                                    "X-Part-SHA256": hashlib.sha256(chunk).hexdigest(),
                                    "Idempotency-Key": f"part:{key}:{number}",
                                },
                            )
                            assert part.status_code in {200, 201}, part.text
                        current = await client.get(path)
                        completed = await client.post(
                            path + "/complete",
                            json={},
                            headers={
                                "If-Match": current.headers["etag"],
                                "Idempotency-Key": "complete:" + key,
                            },
                        )
                        assert completed.status_code == 202, completed.text
                    async with worker_lock:
                        job = await worker._claim()
                        if state["status"] == "uploading":
                            deadline = asyncio.get_running_loop().time() + 60
                            while job is None and asyncio.get_running_loop().time() < deadline:
                                await asyncio.sleep(0.05)
                                job = await worker._claim()
                            assert job is not None, "Upload finalization job was not claimed"
                        if job is not None:
                            await worker._execute(job)
                    return await client.post(
                        base,
                        json={"upload_id": state["upload_id"], **kwargs.pop("data", {})},
                        headers={"Idempotency-Key": key, **kwargs.pop("headers", {})},
                        **kwargs,
                    )

                upload_lock = asyncio.Lock()

                async def upload(*args, **kwargs):
                    async with upload_lock:
                        return await _upload(*args, **kwargs)

                first, repeat = await asyncio.gather(upload(), upload())
                assert first.status_code == repeat.status_code == 202, first.text
                assert first.json() == repeat.json()
                document = first.json()["document_id"]
                assert (await upload(content=b"changed")).status_code == 409
                card = await client.get(base + "/" + document)
                assert card.status_code == 200 and card.headers["etag"] == '"1"'
                assert "storage_key" not in card.json() and "content" not in card.json()
                assert card.json()["size_bytes"] == 11
                operation = await client.get(first.headers["location"])
                assert operation.status_code == 200 and operation.json()["status"] == "queued"
                assert (
                    await client.get(f"/api/v1/projects/{other}/knowledge/documents")
                ).status_code == 404
                assert (
                    await client.get(f"/api/v1/projects/{other}/knowledge/documents/{document}")
                ).status_code == 404
                assert (
                    await client.post(
                        f"/api/v1/projects/{other}/knowledge/documents",
                        headers={"Idempotency-Key": "foreign"},
                        json={"upload_id": document},
                    )
                ).status_code == 404
                assert (await upload(name="../guide.txt", key="unsafe")).status_code == 422
                assert (await upload(name="fake.pdf", key="fake")).status_code == 415
                assert (await upload(content=b"\x00\xff", key="binary")).status_code == 415
                assert (await upload(content=b"", key="empty")).status_code == 422
                assert (await upload(content=b"x" * 50_000_001, key="large")).status_code == 413
                pdf = await upload(
                    name="guide.pdf", content=knowledge_file_factory["pdf"](), key="pdf"
                )
                assert pdf.status_code == 202, pdf.text
                docx = await upload(
                    name="guide.docx", content=knowledge_file_factory["docx"](), key="docx"
                )
                assert docx.status_code == 202, docx.text
                assert (await upload(key="quota")).status_code == 409
                replacement = await upload(
                    key="replace",
                    content=b"replacement",
                    data={"replaces_document_id": document},
                    headers={"If-Match": '"1"'},
                )
                assert replacement.status_code == 202 and replacement.json()["version"] == 2
                assert (
                    await upload(
                        key="stale",
                        data={"replaces_document_id": document},
                        headers={"If-Match": '"1"'},
                    )
                ).status_code == 409
                page = (await client.get(base, params={"limit": 2})).json()
                page2 = (
                    await client.get(base, params={"limit": 2, "cursor": page["next_cursor"]})
                ).json()
                assert len(page["items"]) == len(page2["items"]) == 2
                async with factory() as db:
                    assert await db.scalar(select(func.count()).select_from(KbDocument)) == 4
                    assert (
                        await db.scalar(
                            select(func.count())
                            .select_from(BackgroundJob)
                            .where(BackgroundJob.kind == "knowledge_document_process")
                        )
                        == 4
                    )
                    rows = (await db.scalars(select(KbDocument))).all()
                    for row in rows:
                        assert (tmp_path / "private" / row.storage_key).is_file()
                originals_before = len(list((tmp_path / "private").rglob("assembled")))
                assert originals_before >= 4
                orphan = tmp_path / "private" / UUID(project).hex / uuid4().hex
                orphan.mkdir()
                (orphan / "assembled").write_bytes(b"orphan")
                old = (datetime.now(UTC) - timedelta(days=2)).timestamp()
                os.utime(orphan, (old, old))
                from ai_seller_core.jobs.catalog_upload_cleanup import run_maintenance
                from ai_seller_core.persistence.catalog_pipeline_models import CatalogUploadSession

                await run_maintenance(factory, cfg)
                assert not orphan.exists()
                assert len(list((tmp_path / "private").rglob("assembled"))) == originals_before
                # TTL reclaims unbound files but never the originals owned by documents.

                async with factory() as db, db.begin():
                    await db.execute(
                        update(CatalogUploadSession).values(
                            expires_at=CatalogUploadSession.created_at
                            + text("interval '1 microsecond'")
                        )
                    )
                await run_maintenance(factory, cfg)
                assert len(list((tmp_path / "private").rglob("assembled"))) == 4
                from ai_seller_core.jobs.knowledge_reindex import build_knowledge_document_handler
                from ai_seller_core.persistence.catalog_models import KbChunk

                processor = Worker(
                    queue="knowledge_documents",
                    settings=cfg,
                    session_factory=factory,
                    handlers={
                        "knowledge_document_process": build_knowledge_document_handler(
                            session_factory=factory, settings=cfg
                        )
                    },
                )
                async with factory() as slots, slots.begin():
                    for slot in range(3):
                        await slots.execute(
                            text("SELECT pg_advisory_xact_lock(hashtextextended(:key,0))"),
                            {"key": f"knowledge-document:{project}:{slot}"},
                        )
                    busy = await _claim_ready(processor)
                    assert busy is not None
                    await processor._execute(busy)
                    queued = await client.get("/api/v1/operations/" + busy.id)
                    assert queued.json()["status"] == "queued"
                async with factory() as db, db.begin():
                    deferred = await db.get(BackgroundJob, busy.id)
                    assert deferred.attempts == 0
                    deferred.available_at = datetime.now(UTC)
                for _ in range(4):
                    job = await _claim_ready(processor)
                    assert job is not None
                    await processor._execute(job)
                    operation = await client.get("/api/v1/operations/" + job.id)
                    assert operation.json()["status"] == "succeeded", operation.text
                assert await processor._claim() is None
                async with factory() as db, db.begin():
                    documents = (await db.scalars(select(KbDocument))).all()
                    assert all(row.status == "active" and row.content for row in documents)
                    chunks = (await db.scalars(select(KbChunk))).all()
                    assert chunks and all(c.generation_id is None for c in chunks)
                    ids = {c.id for c in chunks}
                    assert all(
                        c.content_hash == hashlib.sha256(c.content.encode()).hexdigest()
                        for c in chunks
                    )
                    assert all(c.source_metadata["spans"] for c in chunks)
                    assert "private@example.test" not in " ".join(c.content for c in chunks)
                    first_job = await db.get(BackgroundJob, documents[0].operation_id)
                    first_job.status = "pending"
                    first_job.available_at = datetime.now(UTC)
                retried = await _claim_ready(processor)
                assert retried is not None
                await processor._execute(retried)
                async with factory() as db:
                    assert set((await db.scalars(select(KbChunk.id))).all()) == ids

                async def failed_replacement(previous, data, name, key, code):
                    accepted = await upload(
                        name=name,
                        content=data,
                        key=key,
                        data={"replaces_document_id": previous["document_id"]},
                        headers={"If-Match": f'"{previous["version"]}"'},
                    )
                    assert accepted.status_code == 202, accepted.text
                    job = await _claim_ready(processor)
                    assert job is not None and job.id == accepted.json()["operation_id"]
                    await processor._execute(job)
                    operation = await client.get("/api/v1/operations/" + job.id)
                    assert operation.json()["status"] == "failed", operation.text
                    assert operation.json()["error"]["code"] == code
                    card = await client.get(base + "/" + accepted.json()["document_id"])
                    assert card.json()["status"] == "failed"
                    return accepted.json()

                failed = await failed_replacement(
                    pdf.json(),
                    knowledge_file_factory["pdf"](encrypted=True),
                    "protected.pdf",
                    "protected",
                    "knowledge_document_protected",
                )
                failed = await failed_replacement(
                    failed,
                    b"%PDF-1.7 broken",
                    "corrupt.pdf",
                    "corrupt",
                    "knowledge_document_corrupt",
                )
                await failed_replacement(
                    failed,
                    knowledge_file_factory["pdf"](blank=True),
                    "blank.pdf",
                    "blank",
                    "knowledge_document_pdf_no_text",
                )
                failed = await failed_replacement(
                    replacement.json(),
                    b"a" * 500001,
                    "too-long.txt",
                    "too-long",
                    "knowledge_document_limit_exceeded",
                )
                await failed_replacement(
                    failed, b" \n ", "empty.txt", "whitespace", "knowledge_document_empty"
                )
                old_pdf = await client.get(base + "/" + pdf.json()["document_id"])
                assert old_pdf.json()["status"] == "active"
                async with factory() as db:
                    rows = (await db.scalars(select(KbDocument))).all()
                    assert all((tmp_path / "private" / row.storage_key).is_file() for row in rows)
        finally:
            async with engine.begin() as connection:
                await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await engine.dispose()

    asyncio.run(verify())


async def _claim_ready(worker):
    deadline = asyncio.get_running_loop().time() + 60
    job = await worker._claim()
    while job is None and asyncio.get_running_loop().time() < deadline:
        await asyncio.sleep(0.05)
        job = await worker._claim()
    assert job is not None, "Expected a queued document job within sixty seconds"
    return job
