"""Staging, validation, report and fencing against a disposable server schema."""

import asyncio
import hashlib
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import UUID, uuid4

import pytest
from alembic import command
from alembic.config import Config
from fastapi import FastAPI, HTTPException
from fastapi.security import SecurityScopes
from httpx import ASGITransport, AsyncClient
from sqlalchemy import func, insert, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.api.auth import get_current_principal
from ai_seller_core.api.error_handlers import register_exception_handlers
from ai_seller_core.api.v1.router import router
from ai_seller_core.catalog.upload_storage import LocalCatalogStorage
from ai_seller_core.core.config import Settings
from ai_seller_core.jobs.catalog_indexing import import_status
from ai_seller_core.jobs.catalog_upload import build_catalog_upload_handlers
from ai_seller_core.jobs.worker import Worker
from ai_seller_core.main import JsonBodyLimitMiddleware
from ai_seller_core.persistence.access_policy import AccountRole, Principal, missing_scopes
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.catalog import lock_catalog_sync_revision
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogSettings,
    CatalogUploadSession,
)
from ai_seller_core.persistence.models import (
    Account,
    AccountMembership,
    BackgroundJob,
    CatalogImport,
    CatalogSource,
    Product,
    Project,
    ProjectOperator,
    Subscription,
    TariffPlan,
    User,
)


@pytest.mark.parametrize("quota", [500000, 0])
def test_catalog_finalization_end_to_end(tmp_path, caplog, quota):
    async def verify():
        cfg = Settings().model_copy(
            update={
                "catalog_upload_storage_root": str(tmp_path / "private"),
                "catalog_parse_batch_rows": 2,
                "catalog_import_starts_per_hour": 100,
            }
        )
        schema = "test_catalog_finalize_" + uuid4().hex
        engine = create_async_engine(
            cfg.database_url.get_secret_value(),
            pool_pre_ping=True,
            connect_args={
                "timeout": 10,
                "command_timeout": 45,
                "server_settings": {"search_path": schema},
            },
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
                "max_products_per_project": quota,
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
                            "timezone": "Europe/Samara",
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
                frozenset({"projects:read", "projects:write", "dialogs:read"}),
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
                job = await worker._claim()
                assert job is not None and job.id == operation
                await worker._execute(job)
                async with factory() as db, db.begin():
                    row = await db.get(BackgroundJob, operation)
                    assert row.status == "completed", row.last_error

            sources = {}
            store = LocalCatalogStorage(Path(cfg.catalog_upload_storage_root))

            async def ready(files, columns, *, target=project, fmt="csv", mode="snapshot"):
                async with factory() as db, db.begin():
                    source = sources.get((target, fmt))
                    if source is None:
                        source = CatalogSource(
                            project_id=target, kind=fmt, status="active", is_authoritative=True
                        )
                        db.add(source)
                        await db.flush()
                        sources[(target, fmt)] = source
                    manifest = [
                        {
                            "file_key": f"file{i}",
                            "filename": name,
                            "format": fmt,
                            "size_bytes": len(data),
                            "sha256": hashlib.sha256(data).hexdigest(),
                        }
                        for i, (name, data) in enumerate(files)
                    ]
                    mapping = {
                        "schema_version": 1,
                        "encoding": "utf-8-sig",
                        "delimiter": ";",
                        "decimal_separator": ",",
                        "group_separator": " ",
                        "default_currency": "RUB",
                        "attributes": [k[11:] for k in columns if k.startswith("attributes.")],
                        "files": [
                            {
                                "file_key": f"file{i}",
                                "sheets": ["Products"] if fmt == "xlsx" else [],
                                "header_row": 1,
                                "columns": columns,
                            }
                            for i in range(len(files))
                        ],
                    }
                    record = CatalogImport(
                        project_id=target,
                        source_id=source.id,
                        status="ready",
                        mode=mode,
                        manifest=manifest,
                        mapping_snapshot=mapping | {"source_revision": 1},
                    )
                    db.add(record)
                    await db.flush()
                    for item, (_, data) in zip(manifest, files, strict=True):
                        uid = str(uuid4())
                        key = f"{UUID(target).hex}/{UUID(uid).hex}/assembled"
                        path = store.path(key)
                        path.parent.mkdir(parents=True, exist_ok=True)
                        path.write_bytes(data)
                        db.add(
                            CatalogUploadSession(
                                id=uid,
                                project_id=target,
                                import_id=record.id,
                                file_key=item["file_key"],
                                filename=item["filename"],
                                format=fmt,
                                content_type="text/csv"
                                if fmt == "csv"
                                else (
                                    "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
                                ),
                                expected_size=len(data),
                                received_size=len(data),
                                sha256=item["sha256"],
                                part_size=8 * 1024**2,
                                total_parts=1,
                                received_parts=1,
                                status="ready",
                                storage_key=key,
                                expires_at=datetime.now(UTC) + timedelta(days=1),
                            )
                        )
                    return record.id

            parse_worker = Worker(
                queue="catalog_import",
                worker_id="parser-one",
                settings=cfg,
                session_factory=factory,
                handlers=build_catalog_upload_handlers(session_factory=factory, settings=cfg),
            )

            async def execute_parser(operation, chosen=parse_worker):
                job = await chosen._claim()
                assert job and job.id == operation
                await chosen._execute(job)
                async with factory() as db, db.begin():
                    result = await db.get(BackgroundJob, operation)
                    assert result.status == "completed", result.last_error

            async with AsyncClient(
                transport=ASGITransport(app=app), base_url="http://test"
            ) as client:

                async def start(iid, *, target=project, confirmation=False, key=None):
                    path = f"/api/v1/projects/{target}/catalog/imports/{iid}"
                    info = await client.get(path)
                    assert info.status_code == 200, info.text
                    response = await client.post(
                        path + "/start",
                        json={"confirm_empty_snapshot": confirmation},
                        headers={
                            "If-Match": info.headers["etag"],
                            "Idempotency-Key": key or str(uuid4()),
                        },
                    )
                    return path, response

                cols = {
                    "external_id": 1,
                    "name": 2,
                    "price": 3,
                    "stock": 4,
                    "currency": 5,
                    "sku": 6,
                    "parent_external_id": 7,
                    "attributes.color": 8,
                }
                header = "id;name;price;stock;currency;sku;parent;color\n"

                async def parsed(data, columns=cols, *, mode="patch", clear=False):
                    iid = await ready([("price.csv", data.encode())], columns, mode=mode)
                    if clear:
                        async with factory() as db, db.begin():
                            rec = await db.get(CatalogImport, iid)
                            mapping = dict(rec.mapping_snapshot)
                            mapping["files"] = [
                                dict(x, empty_values="clear") for x in mapping["files"]
                            ]
                            rec.mapping_snapshot = mapping
                    path, response = await start(iid)
                    assert response.status_code == 202, response.text
                    await execute_parser(response.json()["operation_id"])
                    result = (await client.get(path)).json()
                    assert result["status"] == "validated", result
                    return iid, path

                async def publish(path, *, run=True):
                    info = await client.get(path)
                    headers = {"If-Match": info.headers["etag"], "Idempotency-Key": str(uuid4())}
                    result = await client.post(path + "/finalize", json={}, headers=headers)
                    assert result.status_code == 202, result.text
                    if run:
                        await execute_parser(result.json()["operation_id"])
                    return result, headers

                async def product(external):
                    async with factory() as db:
                        return await db.scalar(
                            select(Product).where(
                                Product.project_id == project, Product.external_id == external
                            )
                        )

                async def jobs():
                    async with factory() as db:
                        return (
                            await db.scalars(
                                select(BackgroundJob)
                                .where(
                                    BackgroundJob.project_id == project,
                                    BackgroundJob.kind == "catalog_sync_revision",
                                )
                                .order_by(BackgroundJob.created_at)
                            )
                        ).all()

                iid = await ready(
                    [
                        (
                            "initial.csv",
                            (
                                header
                                + "A;Parent;10;2;RUB;00001;;red\nB;Child;20;3;RUB;00002;A;blue\n"
                            ).encode(),
                        )
                    ],
                    cols,
                )
                async with factory() as db, db.begin():
                    source = sources[(project, "csv")]
                    db.add(
                        Product(
                            project_id=project,
                            source_id=source.id,
                            external_id="old",
                            name="Old product",
                            attributes={},
                            status="active",
                        )
                    )
                path, result = await start(iid)
                await execute_parser(result.json()["operation_id"])
                # Preconditions, strict body, roles and tenant fences are real API checks.
                assert (
                    await client.post(
                        path + "/finalize", json={}, headers={"Idempotency-Key": "no-etag"}
                    )
                ).status_code == 428
                assert (
                    await client.post(
                        path + "/finalize",
                        json={"products": []},
                        headers={"Idempotency-Key": "bad-body", "If-Match": '"1"'},
                    )
                ).status_code == 422
                foreign = path.replace(project, other)
                assert (
                    await client.post(
                        foreign + "/finalize",
                        json={},
                        headers={"Idempotency-Key": "foreign", "If-Match": '"1"'},
                    )
                ).status_code == 404
                current[0] = Principal(
                    operator,
                    account,
                    AccountRole.OPERATOR,
                    frozenset({"projects:read", "projects:write", "dialogs:read"}),
                )
                assert (
                    await client.post(
                        path + "/finalize",
                        json={},
                        headers={"Idempotency-Key": "operator", "If-Match": '"1"'},
                    )
                ).status_code == 403
                current[0] = owner
                result, headers = await publish(path, run=False)
                replay = await client.post(path + "/finalize", json={}, headers=headers)
                assert replay.status_code == 202 and replay.json() == result.json()
                assert (
                    await client.post(
                        path + "/finalize",
                        json={},
                        headers=headers | {"Idempotency-Key": "stale-command"},
                    )
                ).status_code == 409
                await execute_parser(result.json()["operation_id"])
                report = (await client.get(path)).json()
                if quota == 0:
                    assert report["status"] == "validated", report
                    assert report["finalization_error"] == "product_quota_exceeded"
                    assert await product("A") is None and await product("B") is None
                    assert (await product("old")).status == "active"
                    assert not await jobs()
                    return
                assert report["status"] == "completed", report
                assert report["statistics"]["created"] == 2
                # A complete nonempty snapshot deactivates an absent product.
                assert report["statistics"]["deactivated"] == 1
                a, b = await product("A"), await product("B")
                assert a.price == Decimal("10") and b.parent_product_id == a.id
                assert (await product("old")).status == "inactive"
                assert a.price_import_id == iid and a.stock_import_id == iid
                assert a.price_confirmed_at is not None and len(a.search_text_hash) == 64
                first_hash, stock_confirmation = a.search_text_hash, a.stock_confirmed_at
                first_jobs = await jobs()
                assert len(first_jobs) == 1 and first_jobs[0].status == "pending"
                assert report["indexing"]["status"] == "pending"
                assert report["indexing"]["operation_id"] == first_jobs[0].id
                async with factory() as db, db.begin():
                    await import_status(
                        db,
                        project,
                        report["indexing"]["catalog_revision"],
                        None,
                        "failed",
                        "search_unavailable",
                    )
                indexed = await client.get(path)
                assert indexed.status_code == 200, indexed.text
                assert indexed.json()["status"] == "completed"
                assert indexed.json()["indexing"]["error_code"] == "search_unavailable"
                assert "catalog_sync_revision" not in parse_worker.handlers

                # Price/stock are factual updates, not semantic text changes.
                iid2, path2 = await parsed(
                    "id;name;price\nA;Parent;11\n", {"external_id": 1, "name": 2, "price": 3}
                )
                source_date = now - timedelta(days=100)
                async with factory() as db, db.begin():
                    rec = await db.get(CatalogImport, iid2)
                    rec.source_as_of = source_date
                await publish(path2)
                a = await product("A")
                assert a.price == Decimal("11") and a.stock == Decimal("2") and a.sku == "00001"
                assert (
                    a.search_text_hash == first_hash and a.stock_confirmed_at == stock_confirmation
                )
                assert a.price_source_as_of == source_date and a.stock_import_id == iid
                second_jobs = await jobs()
                assert second_jobs[-1].payload["search_text_changes"] == 0
                async with factory() as db, db.begin():
                    assert (
                        await lock_catalog_sync_revision(
                            db, project_id=project, operation_id=first_jobs[0].id
                        )
                        is None
                    )
                    assert (
                        await lock_catalog_sync_revision(
                            db, project_id=project, operation_id=second_jobs[-1].id
                        )
                        is not None
                    )
                    assert (
                        await lock_catalog_sync_revision(
                            db, project_id=other, operation_id=second_jobs[-1].id
                        )
                        is None
                    )

                _, unchanged_path = await parsed(
                    "id;name;price\nA;Parent;11\n", {"external_id": 1, "name": 2, "price": 3}
                )
                await publish(unchanged_path)
                report = (await client.get(unchanged_path)).json()
                assert (
                    report["statistics"]["unchanged"] == 1 and report["statistics"]["updated"] == 0
                )
                assert (await jobs())[-1].payload["search_text_changes"] == 0

                # The parser accepts an existing parent; publication validates the merged graph.
                cycle_id, cycle_path = await parsed(
                    "id;name;parent\nA;Parent;B\n",
                    {"external_id": 1, "name": 2, "parent_external_id": 3},
                )
                count = len(await jobs())
                await publish(cycle_path)
                failed = (await client.get(cycle_path)).json()
                assert (
                    failed["status"] == "validated"
                    and failed["finalization_error"] == "invalid_parent_graph"
                ), failed
                assert (await product("A")).parent_product_id is None and len(await jobs()) == count

                # Explicit clear removes only supplied nullable fields/attributes.
                _, clear_path = await parsed(
                    "id;name;sku;color\nA;Parent;;\n",
                    {"external_id": 1, "name": 2, "sku": 3, "attributes.color": 4},
                    clear=True,
                )
                await publish(clear_path)
                a = await product("A")
                assert a.sku is None and "color" not in a.attributes
                assert (await product("B")).attributes == {"color": "blue"}
                assert (await jobs())[-1].payload["search_text_changes"] == 1

                # A DB error on durable intent creation rolls back products and catalog revision.
                _, rollback_path = await parsed(
                    "id;name;price\nA;supplier-secret;99\n",
                    {"external_id": 1, "name": 2, "price": 3},
                )
                async with factory() as db, db.begin():
                    old_rev = await db.scalar(
                        select(CatalogSettings.catalog_revision).where(
                            CatalogSettings.project_id == project
                        )
                    )
                    await db.execute(
                        text("""CREATE FUNCTION reject_catalog_sync() RETURNS trigger
                        LANGUAGE plpgsql AS $$
                       BEGIN IF NEW.kind='catalog_sync_revision' THEN
                         RAISE EXCEPTION 'injected sync failure'; END IF; RETURN NEW; END $$""")
                    )
                    await db.execute(
                        text("""CREATE TRIGGER reject_catalog_sync BEFORE INSERT ON background_jobs
                       FOR EACH ROW EXECUTE FUNCTION reject_catalog_sync()""")
                    )
                count = len(await jobs())
                result, _ = await publish(rollback_path, run=False)
                queued = await parse_worker._claim()
                assert queued.id == result.json()["operation_id"]
                caplog.clear()
                await parse_worker._execute(queued)
                assert "supplier-secret" not in caplog.text
                assert (await product("A")).price == Decimal("11") and len(await jobs()) == count
                async with factory() as db, db.begin():
                    assert (
                        await db.scalar(
                            select(CatalogSettings.catalog_revision).where(
                                CatalogSettings.project_id == project
                            )
                        )
                        == old_rev
                    )
                    job = await db.get(BackgroundJob, queued.id)
                    assert job.status == "retrying" and "supplier-secret" not in job.last_error
                    await db.execute(text("DROP TRIGGER reject_catalog_sync ON background_jobs"))
                    await db.execute(text("DROP FUNCTION reject_catalog_sync()"))
                    job.available_at = datetime.now(UTC)
                await execute_parser(queued.id)
                assert (await product("A")).price == Decimal("99") and len(
                    await jobs()
                ) == count + 1

                # Reclaim the lease during a real product INSERT, not only before processing.
                _, lease_path = await parsed(
                    "id;name;stock\nA;supplier-secret;7\n",
                    {"external_id": 1, "name": 2, "stock": 3},
                )
                result, _ = await publish(lease_path, run=False)
                queued = await parse_worker._claim()
                gate = int(uuid4().hex[:7], 16)
                count = len(await jobs())
                guard = await engine.connect()
                try:
                    await guard.execute(text("SELECT pg_advisory_lock(:gate)"), {"gate": gate})
                    async with factory() as db, db.begin():
                        await db.execute(
                            text(f"""CREATE FUNCTION gate_catalog_write()
                            RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN
                            PERFORM pg_advisory_xact_lock({gate}); RETURN NEW; END $$""")
                        )
                        await db.execute(
                            text("""CREATE TRIGGER gate_catalog_write
                            BEFORE INSERT ON products FOR EACH ROW
                            EXECUTE FUNCTION gate_catalog_write()""")
                        )
                    task = asyncio.create_task(parse_worker._execute(queued))
                    blocked = False
                    for _ in range(120):
                        async with factory() as db:
                            blocked = await db.scalar(
                                text("""SELECT EXISTS(
                              SELECT 1 FROM pg_locks WHERE locktype='advisory'
                              AND objid::bigint=:gate AND NOT granted)"""),
                                {"gate": gate},
                            )
                        if blocked:
                            break
                        await asyncio.sleep(0.05)
                    assert blocked, "Finalizer did not reach the guarded INSERT"
                    async with factory() as db, db.begin():
                        job = await db.get(BackgroundJob, queued.id)
                        job.lease_owner = "replacement"
                        job.attempts += 1
                    await guard.execute(text("SELECT pg_advisory_unlock(:gate)"), {"gate": gate})
                    await task
                finally:
                    await guard.execute(text("SELECT pg_advisory_unlock(:gate)"), {"gate": gate})
                    await guard.close()
                assert (await product("A")).stock == Decimal("2")
                assert len(await jobs()) == count
                async with factory() as db, db.begin():
                    await db.execute(text("DROP TRIGGER gate_catalog_write ON products"))
                    await db.execute(text("DROP FUNCTION gate_catalog_write()"))
                    job = await db.get(BackgroundJob, queued.id)
                    assert job.status == "processing" and job.lease_owner == "replacement"
                    job.lease_until = datetime.now(UTC) - timedelta(seconds=1)
                await execute_parser(queued.id)
                assert (await product("A")).stock == Decimal("7")

                # Snapshot errors never apply a partial replacement.
                _, bad_path = await parsed(
                    "id;name;price\nA;Parent;NaN\n",
                    {"external_id": 1, "name": 2, "price": 3},
                    mode="snapshot",
                )
                info = await client.get(bad_path)
                assert (
                    await client.post(
                        bad_path + "/finalize",
                        json={},
                        headers={"If-Match": info.headers["etag"], "Idempotency-Key": str(uuid4())},
                    )
                ).status_code == 409
                assert (await product("B")).status == "active"

                # Concurrent validated imports are fenced by their base catalog revision.
                _, p1 = await parsed("id;name\nC;Third\n", {"external_id": 1, "name": 2})
                _, p2 = await parsed("id;name\nD;Fourth\n", {"external_id": 1, "name": 2})
                await publish(p1)
                info = await client.get(p2)
                stale = await client.post(
                    p2 + "/finalize",
                    json={},
                    headers={"If-Match": info.headers["etag"], "Idempotency-Key": str(uuid4())},
                )
                assert (
                    stale.status_code == 409
                    and stale.json()["error"]["code"] == "catalog_revision_conflict"
                ), stale.text
                assert await product("D") is None

                # Empty snapshots require explicit confirmation before deactivation.
                empty_id, empty_path = await parsed(
                    "id;name\n", {"external_id": 1, "name": 2}, mode="snapshot"
                )
                info = await client.get(empty_path)
                assert (
                    await client.post(
                        empty_path + "/finalize",
                        json={},
                        headers={"If-Match": info.headers["etag"], "Idempotency-Key": str(uuid4())},
                    )
                ).status_code == 409
                _, res = await start(empty_id, confirmation=True)
                await execute_parser(res.json()["operation_id"])
                await publish(empty_path)
                report = (await client.get(empty_path)).json()
                assert (
                    report["status"] == "completed" and report["statistics"]["deactivated"] == 3
                ), report
                async with factory() as db:
                    assert (
                        await db.scalar(
                            select(func.count())
                            .select_from(Product)
                            .where(Product.project_id == project, Product.status == "active")
                        )
                        == 0
                    )
                assert (await jobs())[-1].payload["catalog_revision"] == report["indexing"][
                    "catalog_revision"
                ]

                # A queued finalization can be cancelled before it publishes anything.
                _, cancel_path = await parsed(
                    "id;name\nE;Cancelled\n", {"external_id": 1, "name": 2}
                )
                res, _ = await publish(cancel_path, run=False)
                info = await client.get(cancel_path)
                cancelled = await client.post(
                    cancel_path + "/cancel",
                    json={},
                    headers={"If-Match": info.headers["etag"], "Idempotency-Key": str(uuid4())},
                )
                assert cancelled.status_code == 202
                await execute_parser(res.json()["operation_id"])
                await run_job(cancelled.json()["operation_id"])
                assert (await client.get(cancel_path)).json()["status"] == "cancelled"
                assert await product("E") is None

                # Changing source configuration keeps the old published catalog in service,
                # but invalidates a queued publication from the old source revision.
                _, source_path = await parsed(
                    "id;name\nF;Obsolete source\n", {"external_id": 1, "name": 2}
                )
                res, _ = await publish(source_path, run=False)
                sync = (await jobs())[-1]
                source_route = f"/api/v1/projects/{project}/catalog/source"
                info = await client.get(source_route)
                selected = await client.put(
                    source_route,
                    json={"kind": "csv"},
                    headers={"If-Match": info.headers["etag"], "Idempotency-Key": str(uuid4())},
                )
                assert selected.status_code == 200, selected.text
                async with factory() as db, db.begin():
                    assert (
                        await lock_catalog_sync_revision(
                            db, project_id=project, operation_id=sync.id
                        )
                        is not None
                    )
                await execute_parser(res.json()["operation_id"])
                report = (await client.get(source_path)).json()
                assert report["status"] == "validated"
                assert report["finalization_error"] == "source_revision_conflict"
                assert await product("F") is None
        finally:
            async with engine.begin() as connection:
                await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await engine.dispose()

    asyncio.run(verify())
