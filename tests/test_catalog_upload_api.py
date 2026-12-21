"""Real API, worker, disk and billing entitlements in a disposable server DB schema."""

import asyncio
import hashlib
import json
import os
import time
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from fastapi import FastAPI, HTTPException
from fastapi.security import SecurityScopes
from httpx import ASGITransport, AsyncClient
from openpyxl import Workbook
from pydantic import SecretStr
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.api.auth import get_current_principal
from ai_seller_core.api.error_handlers import register_exception_handlers
from ai_seller_core.api.v1.router import router
from ai_seller_core.core.config import Settings
from ai_seller_core.jobs.catalog_indexing import build_catalog_indexing_handlers
from ai_seller_core.jobs.catalog_upload import build_catalog_upload_handlers
from ai_seller_core.jobs.worker import Worker
from ai_seller_core.main import JsonBodyLimitMiddleware
from ai_seller_core.persistence.access_policy import AccountRole, Principal, missing_scopes
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.catalog_pipeline_models import CatalogUploadSession
from ai_seller_core.persistence.meilisearch import (
    INDEX_ACTIONS,
    SEARCH_ACTIONS,
    search_index_lifespan,
)
from ai_seller_core.persistence.models import (
    Account,
    AccountMembership,
    BackgroundJob,
    CatalogImport,
    Product,
    Project,
    ProjectOperator,
    Subscription,
    TariffPlan,
    User,
)
from ai_seller_core.persistence.price_service import cleanup_catalog_uploads, prefix
from ai_seller_core.prices.upload_storage import LocalCatalogStorage, UploadStorageError


def peak_rss_kib():
    try:
        import resource

        return resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    except ImportError:
        return None


def test_catalog_upload_api_resume_worker_and_isolation(tmp_path):
    async def verify():
        cfg = Settings().model_copy(
            update={"catalog_upload_storage_root": str(tmp_path / "private")}
        )
        schema = "test_catalog_upload_" + uuid4().hex
        engine = create_async_engine(
            cfg.database_url.get_secret_value(),
            connect_args={"server_settings": {"search_path": schema}},
        )
        factory = async_sessionmaker(engine, expire_on_commit=False)
        migration = Config(str(Path(__file__).resolve().parents[1] / "alembic.ini"))
        migration.set_main_option(
            "script_location", str(Path(__file__).resolve().parents[1] / "migrations")
        )

        def upgrade(connection):
            migration.attributes["connection"] = connection
            command.upgrade(migration, "head")

        try:
            async with engine.begin() as connection:
                await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
                await connection.run_sync(upgrade)
            account, project, other, user, operator, membership, plan = [
                str(uuid4()) for _ in range(7)
            ]
            now = datetime.now(UTC)
            features = {
                "llm_calls_enabled": True,
                "catalog_import_enabled": True,
                "knowledge_base_enabled": True,
                "multi_channel_enabled": False,
            }
            quotas = {
                "max_projects": 10,
                "max_catalog_sources_per_project": 2,
                "max_products_per_project": 500000,
                "max_kb_documents_per_project": 10,
            }
            async with factory() as db, db.begin():
                await db.execute(insert(Account).values(id=account, status="active"))
                await db.execute(insert(User), [{"id": user}, {"id": operator}])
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
                    insert(AccountMembership).values(
                        id=membership,
                        account_id=account,
                        user_id=operator,
                        role="operator",
                        status="active",
                    )
                )
                await db.execute(
                    insert(ProjectOperator).values(
                        account_id=account,
                        project_id=project,
                        membership_id=membership,
                        status="active",
                    )
                )
                await db.execute(
                    insert(TariffPlan).values(
                        id=plan,
                        code=plan,
                        version=1,
                        name="Catalog test",
                        is_active=True,
                        included_agents=1,
                        max_agents=3,
                        features=features,
                        limits=quotas,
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
                            "limits": quotas,
                            "included_agents": 1,
                            "max_agents": 3,
                        },
                    )
                )
            owner = Principal(
                user,
                account,
                AccountRole.OWNER,
                frozenset({"projects:read", "projects:write"}),
            )
            current = [owner]
            app = FastAPI()
            app.state.settings = cfg
            register_exception_handlers(app)
            app.include_router(router)
            app.add_middleware(JsonBodyLimitMiddleware, max_body_bytes=2 * 1024**2)

            async def session_override():
                async with factory() as db:
                    yield db

            async def principal_override(scopes: SecurityScopes):
                if missing_scopes(current[0], scopes.scopes):
                    raise HTTPException(403)
                return current[0]

            app.dependency_overrides[get_session] = session_override
            app.dependency_overrides[get_current_principal] = principal_override
            worker = Worker(
                queue="catalog_upload",
                settings=cfg,
                session_factory=factory,
                handlers=build_catalog_upload_handlers(session_factory=factory, settings=cfg),
            )

            async def run_job(operation):
                queued = await client.get("/api/v1/operations/" + operation)
                assert queued.status_code == 200 and queued.json()["status"] == "queued"
                job = await worker._claim()
                assert job is not None and job.id == operation
                await worker._execute(job)
                async with factory() as db, db.begin():
                    row = await db.get(BackgroundJob, operation)
                    assert row.status == "completed", row.last_error
                completed = await client.get("/api/v1/operations/" + operation)
                assert completed.status_code == 200 and completed.json()["status"] == "succeeded"
                assert "result" not in completed.json()

            base = f"/api/v1/projects/{project}/catalog"
            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:
                uploads_base = f"/api/v1/projects/{project}/uploads"

                async def create_upload_for(import_path, **kwargs):
                    kwargs["json"] = {
                        **kwargs["json"],
                        "purpose": "catalog",
                        "import_id": import_path.rsplit("/", 1)[1],
                    }
                    return await client.post(uploads_base, **kwargs)

                settings = await client.get(base + "/settings")
                assert settings.status_code == 200 and settings.json()["revision"] == 0
                assert settings.headers["etag"] == '"0"'
                assert settings.headers["cache-control"] == "no-store"
                missing = await client.patch(
                    base + "/settings",
                    json={"price_ttl_seconds": 3600},
                    headers={"Idempotency-Key": "ttl-missing"},
                )
                assert missing.status_code == 428
                for value in (0, True, "3600", 2147483648):
                    invalid = await client.patch(
                        base + "/settings",
                        json={"price_ttl_seconds": value},
                        headers={"If-Match": '"0"', "Idempotency-Key": str(uuid4())},
                    )
                    assert invalid.status_code == 422
                ttl_body = {"price_ttl_seconds": 3600, "stock_ttl_seconds": 60}
                ttl_headers = {"If-Match": '"0"', "Idempotency-Key": "ttl"}
                saved = await client.patch(base + "/settings", json=ttl_body, headers=ttl_headers)
                assert saved.status_code == 200 and saved.json()["revision"] == 1, saved.text
                replay = await client.patch(base + "/settings", json=ttl_body, headers=ttl_headers)
                assert replay.json() == saved.json()
                assert (await client.get(base + "/source")).json()["revision"] == 0
                conflict = await client.patch(
                    base + "/settings",
                    json={"stock_ttl_seconds": None},
                    headers={"If-Match": '"0"', "Idempotency-Key": "stale-ttl"},
                )
                assert conflict.status_code == 409
                unchanged = await client.patch(
                    base + "/settings",
                    json={"price_ttl_seconds": 3600},
                    headers={"If-Match": '"1"', "Idempotency-Key": "same-ttl"},
                )
                assert unchanged.json()["revision"] == 1
                cleared = await client.patch(
                    base + "/settings",
                    json={"stock_ttl_seconds": None},
                    headers={"If-Match": '"1"', "Idempotency-Key": "clear-stock-ttl"},
                )
                assert cleared.json()["revision"] == 2
                assert cleared.json()["stock_ttl_seconds"] is None
                assert cleared.json()["price_ttl_seconds"] == 3600
                current[0] = Principal(
                    user,
                    str(uuid4()),
                    AccountRole.OWNER,
                    frozenset({"projects:read", "projects:write"}),
                )
                assert (await client.get(base + "/settings")).status_code == 404
                current[0] = Principal(
                    operator, account, AccountRole.OPERATOR, frozenset({"dialogs:read"})
                )
                assert (await client.get(base + "/settings")).status_code == 200
                assert (
                    await client.patch(
                        base + "/settings",
                        json={},
                        headers={"If-Match": '"2"', "Idempotency-Key": "operator-ttl"},
                    )
                ).status_code == 403
                current[0] = owner
                source = await client.put(
                    base + "/source",
                    json={"kind": "csv"},
                    headers={"If-Match": '"0"', "Idempotency-Key": "source"},
                )
                assert source.status_code == 200, source.text
                revision = source.json()["revision"]
                body = b"id;name\n" + b"".join(
                    f"p{i:06d};".encode() + b"x" * 170 + b"\n" for i in range(101000)
                )
                assert 17 * 1024**2 <= len(body) < 18 * 1024**2

                async def draft(payload=body, key="import", declared_hash=None, fmt="csv"):
                    response = await client.post(
                        base + "/imports",
                        json={
                            "source_revision": revision,
                            "files": [
                                {
                                    "file_key": "main",
                                    "filename": "price." + fmt,
                                    "format": fmt,
                                    "size_bytes": len(payload),
                                    "sha256": declared_hash or hashlib.sha256(payload).hexdigest(),
                                }
                            ],
                        },
                        headers={"Idempotency-Key": key},
                    )
                    assert response.status_code == 201, response.text
                    return response

                created = await draft()
                record = created.json()
                path = base + "/imports/" + record["id"]
                again = await draft()
                assert again.json()["id"] == record["id"]
                bad = await client.post(
                    base + "/imports",
                    json={
                        "source_revision": revision,
                        "files": [
                            {
                                "file_key": "main",
                                "filename": "large.csv",
                                "format": "csv",
                                "size_bytes": 65 * 1024**2,
                                "sha256": "a" * 64,
                            }
                        ],
                    },
                    headers={"Idempotency-Key": "oversize"},
                )
                assert bad.status_code == 413
                upload_response = await create_upload_for(
                    path,
                    json={"file_key": "main", "content_type": "text/csv"},
                    headers={"Idempotency-Key": "upload", "If-Match": created.headers["etag"]},
                )
                assert upload_response.status_code == 201, upload_response.text
                upload = upload_response.json()
                upath = uploads_base + "/" + upload["upload_id"]
                assert upload["total_parts"] == 3
                assert "storage_key" not in upload

                async def part(number, data, key=None, checksum=None):
                    async def chunks():
                        for offset in range(0, len(data), 65536):
                            yield data[offset : offset + 65536]

                    return await client.put(
                        upath + f"/parts/{number}",
                        content=chunks(),
                        headers={
                            "Content-Type": "application/octet-stream",
                            "Idempotency-Key": key or f"part:{number}",
                            "X-Part-SHA256": checksum or hashlib.sha256(data).hexdigest(),
                        },
                    )

                size = upload["part_size"]
                first = await part(1, body[:size])
                assert first.status_code == 201, first.text
                repeat = await part(1, body[:size])
                assert repeat.status_code == 200, repeat.text
                conflict = await part(1, b"y" * size, key="conflict")
                assert conflict.status_code == 409
                corrupt = await part(2, body[size : 2 * size], key="corrupt", checksum="0" * 64)
                assert corrupt.status_code == 422
                too_large = await part(2, b"x" * (size + 1), key="large-part")
                assert too_large.status_code in {413, 422}
                resumed = await client.get(upath)
                assert resumed.json()["accepted_parts"] == [1]
                assert resumed.json()["missing_parts"] == [2, 3]
                missing = await client.post(
                    upath + "/complete",
                    json={},
                    headers={"If-Match": resumed.headers["etag"], "Idempotency-Key": "missing"},
                )
                assert missing.status_code == 422
                foreign = upath.replace(project, other)
                assert (await client.get(foreign)).status_code == 404
                current[0] = Principal(
                    operator,
                    account,
                    AccountRole.OPERATOR,
                    frozenset({"dialogs:read", "dialogs:write"}),
                )
                assert (await client.get(upath)).status_code == 200
                assert (await client.get(foreign)).status_code == 403
                denied = await create_upload_for(
                    path,
                    json={"file_key": "main", "content_type": "text/csv"},
                    headers={"Idempotency-Key": "upload", "If-Match": created.headers["etag"]},
                )
                assert denied.status_code == 403
                current[0] = owner
                assert (await part(2, body[size : 2 * size])).status_code == 201
                assert (await part(3, body[2 * size :])).status_code == 201
                resumed = await client.get(upath)
                assert resumed.json()["received_size"] == len(body)
                finished = await client.post(
                    upath + "/complete",
                    json={},
                    headers={"If-Match": resumed.headers["etag"], "Idempotency-Key": "finish"},
                )
                assert finished.status_code == 202, finished.text
                await run_job(finished.json()["operation_id"])
                ready = await client.get(upath)
                assert ready.json()["status"] == "ready", ready.text
                after_complete = await part(1, body[:size], key="part-after-complete")
                assert after_complete.status_code == 200, after_complete.text
                state = await client.get(path)
                assert state.json()["status"] == "ready"
                stale = await client.post(
                    path + "/preview",
                    json={},
                    headers={"If-Match": '"1"', "Idempotency-Key": "stale-preview"},
                )
                assert stale.status_code == 409
                preview = await client.post(
                    path + "/preview",
                    json={},
                    headers={"If-Match": state.headers["etag"], "Idempotency-Key": "preview"},
                )
                assert preview.status_code == 202, preview.text
                await run_job(preview.json()["operation_id"])
                sample = await client.get(path + "/preview")
                assert sample.json()["ready"], sample.text
                assert len(sample.json()["files"][0]["sheets"][0]["sample_rows"]) == 5

                async def validate_large(import_path, rows, columns, *, publish=False):
                    started = time.perf_counter()
                    state = await client.get(import_path)
                    mapped = await client.patch(
                        import_path + "/mapping",
                        json={
                            "source_revision": revision,
                            "mapping": {
                                "files": [
                                    {
                                        "file_key": "main",
                                        "sheets": ["Products"] if publish else [],
                                        "columns": columns,
                                    }
                                ]
                            },
                        },
                        headers={
                            "If-Match": state.headers["etag"],
                            "Idempotency-Key": str(uuid4()),
                        },
                    )
                    assert mapped.status_code == 200, mapped.text
                    requested = await client.post(
                        import_path + "/start",
                        json={},
                        headers={
                            "If-Match": mapped.headers["etag"],
                            "Idempotency-Key": str(uuid4()),
                        },
                    )
                    assert requested.status_code == 202, requested.text
                    parser = Worker(
                        queue="catalog_import",
                        settings=cfg,
                        session_factory=factory,
                        handlers=build_catalog_upload_handlers(
                            session_factory=factory, settings=cfg
                        ),
                    )
                    claimed = await parser._claim()
                    assert claimed and claimed.id == requested.json()["operation_id"]
                    await parser._execute(claimed)
                    state = await client.get(import_path)
                    assert state.json()["status"] == "validated", state.text
                    assert state.json()["progress"]["processed"] == rows, state.text
                    assert state.json()["error_count"] == 0
                    parse_seconds = time.perf_counter() - started
                    if publish:
                        requested = await client.post(
                            import_path + "/finalize",
                            json={},
                            headers={
                                "If-Match": state.headers["etag"],
                                "Idempotency-Key": str(uuid4()),
                            },
                        )
                        assert requested.status_code == 202, requested.text
                        claimed = await parser._claim()
                        assert claimed and claimed.id == requested.json()["operation_id"]
                        await parser._execute(claimed)
                        state = await client.get(import_path)
                        assert state.json()["status"] == "completed", state.text
                    storage_bytes = sum(
                        p.stat().st_size
                        for p in Path(cfg.catalog_upload_storage_root).rglob("*")
                        if p.is_file()
                    )
                    print(
                        "CATALOG_ACCEPTANCE "
                        + json.dumps(
                            {
                                "format": "xlsx" if publish else "csv",
                                "rows": rows,
                                "file_bytes": len(xlsx) if publish else len(body),
                                "parse_seconds": round(parse_seconds, 3),
                                "parse_finalize_seconds": round(time.perf_counter() - started, 3),
                                "test_process_peak_rss_kib": peak_rss_kib(),
                                "private_storage_bytes": storage_bytes,
                            }
                        )
                    )

                await validate_large(path, 101000, {"external_id": 1, "name": 2})
                state = await client.get(path)
                cancelled = await client.post(
                    path + "/cancel",
                    json={},
                    headers={"If-Match": state.headers["etag"], "Idempotency-Key": "cancel"},
                )
                assert cancelled.status_code == 202, cancelled.text
                await run_job(cancelled.json()["operation_id"])
                assert (await client.get(path)).json()["status"] == "cancelled"
                assert not list(Path(cfg.catalog_upload_storage_root).glob("*/*/part-*"))

                small = await draft(b"id;name\n1;valid\n", key="expire")
                small_path = base + "/imports/" + small.json()["id"]
                expires = await create_upload_for(
                    small_path,
                    json={"file_key": "main", "content_type": "text/csv"},
                    headers={"If-Match": small.headers["etag"], "Idempotency-Key": "expires"},
                )
                assert expires.status_code == 201
                async with factory() as db, db.begin():
                    await db.execute(
                        update(CatalogUploadSession)
                        .where(CatalogUploadSession.id == expires.json()["upload_id"])
                        .values(
                            created_at=now - timedelta(days=3), expires_at=now - timedelta(days=1)
                        )
                    )
                    await db.execute(
                        update(CatalogImport)
                        .where(CatalogImport.id == small.json()["id"])
                        .values(created_at=now - timedelta(days=3))
                    )
                expired_path = uploads_base + "/" + expires.json()["upload_id"]
                failed = await client.put(
                    expired_path + "/parts/1",
                    content=b"id;name\n1;valid\n",
                    headers={
                        "Content-Type": "application/octet-stream",
                        "Idempotency-Key": "expired",
                        "X-Part-SHA256": "a" * 64,
                    },
                )
                assert failed.status_code == 410, failed.text
                store = LocalCatalogStorage(Path(cfg.catalog_upload_storage_root))
                async with factory() as db, db.begin():
                    row = await db.get(CatalogUploadSession, expires.json()["upload_id"])
                    blocked = store.path(prefix(row) + "/assembled").parent
                blocked.parent.mkdir(parents=True, exist_ok=True)
                blocked.write_bytes(b"not a directory")
                with pytest.raises((OSError, UploadStorageError)):
                    await cleanup_catalog_uploads(factory, cfg, store)
                async with factory() as db, db.begin():
                    claimed = await db.get(CatalogImport, small.json()["id"])
                    assert claimed.status == "failed"
                    assert claimed.statistics["storage_cleanup_pending"] is True
                blocked.unlink()
                assert (
                    await cleanup_catalog_uploads(
                        factory, cfg, LocalCatalogStorage(Path(cfg.catalog_upload_storage_root))
                    )
                    == 1
                )
                async with factory() as db, db.begin():
                    row = await db.get(CatalogUploadSession, expires.json()["upload_id"])
                    assert row.status == "expired"
                    assert (
                        not LocalCatalogStorage(Path(cfg.catalog_upload_storage_root))
                        .path(prefix(row) + "/assembled")
                        .parent.exists()
                    )

                # Final checksum failure is durable, and failed uploads can be cancelled.
                tiny = b"id;name\n1;valid\n"
                badfile = await draft(tiny, key="bad-file", declared_hash="0" * 64)
                badpath = base + "/imports/" + badfile.json()["id"]
                badupload = await create_upload_for(
                    badpath,
                    json={"file_key": "main", "content_type": "text/csv"},
                    headers={"If-Match": badfile.headers["etag"], "Idempotency-Key": "bad-upload"},
                )
                assert badupload.status_code == 201, badupload.text
                upath = uploads_base + "/" + badupload.json()["upload_id"]
                assert (await part(1, tiny, key="bad-file-part")).status_code == 201
                state = await client.get(upath)
                check = await client.post(
                    upath + "/complete",
                    json={},
                    headers={"If-Match": state.headers["etag"], "Idempotency-Key": "bad-check"},
                )
                assert check.status_code == 202, check.text
                await run_job(check.json()["operation_id"])
                failed_import = await client.get(badpath)
                assert failed_import.json()["status"] == "failed"
                assert failed_import.json()["error_code"] == "file_checksum_mismatch"
                cancel_bad = await client.post(
                    badpath + "/cancel",
                    json={},
                    headers={
                        "If-Match": failed_import.headers["etag"],
                        "Idempotency-Key": "cancel-bad",
                    },
                )
                assert cancel_bad.status_code == 202, cancel_bad.text
                await run_job(cancel_bad.json()["operation_id"])

                # Exercise XLSX through the same HTTP and durable worker path, not just storage.
                workbook = Workbook(write_only=True)
                sheet = workbook.create_sheet("Products")
                sheet.append(["id", "name", "description"])
                for number in range(23000):
                    sheet.append([str(number), "Product " + str(number), os.urandom(720).hex()])
                xlsx_path = tmp_path / "real-large.xlsx"
                workbook.save(xlsx_path)
                xlsx = xlsx_path.read_bytes()
                assert len(xlsx) >= 17 * 1024**2
                source2 = await client.put(
                    base + "/source",
                    json={"kind": "xlsx"},
                    headers={"If-Match": source.headers["etag"], "Idempotency-Key": "xlsx-source"},
                )
                assert source2.status_code == 200, source2.text
                revision = source2.json()["revision"]
                xdraft = await draft(xlsx, key="xlsx-import", fmt="xlsx")
                xpath = base + "/imports/" + xdraft.json()["id"]
                xu = await create_upload_for(
                    xpath,
                    json={
                        "file_key": "main",
                        "content_type": (
                            "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                        ),
                    },
                    headers={"If-Match": xdraft.headers["etag"], "Idempotency-Key": "xlsx-upload"},
                )
                assert xu.status_code == 201, xu.text
                upath = uploads_base + "/" + xu.json()["upload_id"]
                for number in range(1, xu.json()["total_parts"] + 1):
                    result = await part(
                        number, xlsx[(number - 1) * size : number * size], key=f"xlsx:{number}"
                    )
                    assert result.status_code == 201, result.text
                state = await client.get(upath)
                result = await client.post(
                    upath + "/complete",
                    json={},
                    headers={"If-Match": state.headers["etag"], "Idempotency-Key": "xlsx-complete"},
                )
                assert result.status_code == 202, result.text
                await run_job(result.json()["operation_id"])
                assert (await client.get(upath)).json()["status"] == "ready"
                state = await client.get(xpath)
                result = await client.post(
                    xpath + "/preview",
                    json={},
                    headers={"If-Match": state.headers["etag"], "Idempotency-Key": "xlsx-preview"},
                )
                assert result.status_code == 202, result.text
                await run_job(result.json()["operation_id"])
                sample = (await client.get(xpath + "/preview")).json()
                assert sample["ready"] and sample["files"][0]["sheets"][0]["name"] == "Products"
                await validate_large(
                    xpath, 23000, {"external_id": 1, "name": 2, "description": 3}, publish=True
                )
                # Large-file PostgreSQL publication proceeds into the real indexing adapter.
                credentials = os.environ.get("MEILISEARCH_TEST_MASTER_KEY_FILE")
                if credentials:
                    raw = Path(credentials).read_text()
                    master = next(
                        line.split("=", 1)[1].strip().strip("\"'")
                        for line in raw.splitlines()
                        if line.startswith("MEILI_MASTER_KEY=")
                    )
                    suffix = uuid4().hex
                    index_cfg = cfg.model_copy(
                        update={
                            "meilisearch_index_products": "test_products_" + suffix,
                            "meilisearch_index_kb_chunks": "test_knowledge_" + suffix,
                        }
                    )
                    async with search_index_lifespan(
                        index_cfg, admin_key=SecretStr(master)
                    ) as admin:
                        keys = []
                        try:
                            await admin.provision()
                            for role, actions in (
                                ("read", SEARCH_ACTIONS),
                                ("write", INDEX_ACTIONS),
                            ):
                                keys.append(
                                    await admin._request(
                                        "POST",
                                        "keys",
                                        body={
                                            "name": "temporary-acceptance-" + role + suffix,
                                            "actions": actions,
                                            "indexes": [admin.products, admin.knowledge],
                                            "expiresAt": None,
                                        },
                                        admin=True,
                                    )
                                )
                            configured = index_cfg.model_copy(
                                update={
                                    "meilisearch_search_api_key": SecretStr(keys[0]["key"]),
                                    "meilisearch_api_key": SecretStr(keys[1]["key"]),
                                }
                            )
                            async with search_index_lifespan(configured) as index:
                                started = time.perf_counter()
                                sync = Worker(
                                    queue="catalog_sync",
                                    settings=configured,
                                    session_factory=factory,
                                    handlers=build_catalog_indexing_handlers(
                                        session_factory=factory,
                                        embedding_provider_factory=None,
                                        search_index=index,
                                    ),
                                )
                                claimed = await sync._claim()
                                assert claimed is not None
                                await sync._execute(claimed)
                                state = await client.get(xpath)
                                assert (
                                    state.status_code == 200
                                    and state.json()["indexing"]["status"] == "ready"
                                ), state.text
                                assert (
                                    await index.scoped_document_count(
                                        project_id=project,
                                        generation_id=state.json()["indexing"]["generation_id"],
                                    )
                                    == 23000
                                )
                                async with factory() as db:
                                    assert (
                                        await db.scalar(
                                            select(func.count())
                                            .select_from(Product)
                                            .where(Product.project_id == project)
                                        )
                                        == 23000
                                    )
                                    database_bytes = await db.scalar(
                                        text(
                                            "SELECT coalesce(sum(pg_total_relation_size("
                                            "format('%I.%I',schemaname,tablename)::regclass)),0) "
                                            "FROM pg_tables WHERE schemaname=current_schema()"
                                        )
                                    )
                                print(
                                    "CATALOG_ACCEPTANCE "
                                    + json.dumps(
                                        {
                                            "phase": "meilisearch_keyword",
                                            "rows": 23000,
                                            "seconds": round(time.perf_counter() - started, 3),
                                            "embedding_calls": 0,
                                            "embedding_cost_dancoin": "0",
                                            "test_process_peak_rss_kib": peak_rss_kib(),
                                            "temporary_schema_bytes": int(database_bytes),
                                        }
                                    )
                                )
                        finally:
                            for name in (admin.products, admin.knowledge):
                                await admin._wait(
                                    await admin._request("DELETE", f"indexes/{name}", admin=True),
                                    admin=True,
                                )
                            for key in keys:
                                response = await admin.client.delete(
                                    "keys/" + key["uid"],
                                    headers={"Authorization": "Bearer " + master},
                                )
                                assert response.status_code in {204, 404}

                # Multiple files share one manifest and cannot make the import ready partially.
                book = Workbook(write_only=True)
                sheet = book.create_sheet("Products")
                sheet.append(["id", "name"])
                sheet.append(["001", "Small"])
                small_xlsx = tmp_path / "small.xlsx"
                book.save(small_xlsx)
                data = small_xlsx.read_bytes()
                manifest = [
                    {
                        "file_key": name,
                        "filename": name + ".xlsx",
                        "format": "xlsx",
                        "size_bytes": len(data),
                        "sha256": hashlib.sha256(data).hexdigest(),
                    }
                    for name in ("one", "two")
                ]
                multi = await client.post(
                    base + "/imports",
                    json={"mode": "snapshot", "source_revision": revision, "files": manifest},
                    headers={"Idempotency-Key": "multiple-files"},
                )
                assert multi.status_code == 201, multi.text
                mpath = base + "/imports/" + multi.json()["id"]
                for name in ("one", "two"):
                    state = await client.get(mpath)
                    result = await create_upload_for(
                        mpath,
                        json={
                            "file_key": name,
                            "content_type": (
                                "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                            ),
                        },
                        headers={
                            "If-Match": state.headers["etag"],
                            "Idempotency-Key": "multi:" + name,
                        },
                    )
                    assert result.status_code == 201, result.text
                    upath = uploads_base + "/" + result.json()["upload_id"]
                    result = await part(1, data, key="multi-part:" + name)
                    assert result.status_code == 201, result.text
                    state = await client.get(upath)
                    result = await client.post(
                        upath + "/complete",
                        json={},
                        headers={
                            "If-Match": state.headers["etag"],
                            "Idempotency-Key": "multi-complete:" + name,
                        },
                    )
                    assert result.status_code == 202, result.text
                    await run_job(result.json()["operation_id"])
                    state = await client.get(mpath)
                    assert state.json()["status"] == ("uploading" if name == "one" else "ready")
                    if name == "one":
                        premature = await client.post(
                            mpath + "/preview",
                            json={},
                            headers={
                                "If-Match": state.headers["etag"],
                                "Idempotency-Key": "multi-premature",
                            },
                        )
                        assert premature.status_code == 409

                # Quotas and entitlements are real backend checks, not frontend validation.
                app.state.settings = cfg.model_copy(update={"catalog_upload_project_bytes": 1})
                quota = await client.post(
                    base + "/imports",
                    json={"source_revision": revision, "files": manifest},
                    headers={"Idempotency-Key": "disk-quota"},
                )
                assert quota.status_code == 413, quota.text
                assert quota.json()["error"]["code"] == "storage_quota_exceeded"
                app.state.settings = cfg
                async with factory() as db, db.begin():
                    await db.execute(
                        update(Subscription)
                        .where(Subscription.account_id == account)
                        .values(
                            current_period_start=now - timedelta(days=30),
                            current_period_end=now - timedelta(hours=1),
                        )
                    )
                unpaid = await client.post(
                    base + "/imports",
                    json={"source_revision": revision, "files": manifest},
                    headers={"Idempotency-Key": "expired-subscription"},
                )
                assert unpaid.status_code == 402, unpaid.text
        finally:
            async with engine.begin() as connection:
                await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await engine.dispose()

    asyncio.run(verify())
