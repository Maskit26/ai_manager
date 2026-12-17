"""Staging, validation, report and fencing against a disposable server schema."""

import asyncio
import csv
import hashlib
import io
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
from openpyxl import Workbook
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.api.auth import get_current_principal
from ai_seller_core.api.error_handlers import register_exception_handlers
from ai_seller_core.api.v1.router import router
from ai_seller_core.catalog.upload_storage import LocalCatalogStorage
from ai_seller_core.core.config import Settings
from ai_seller_core.jobs.catalog_upload import build_catalog_upload_handlers
from ai_seller_core.jobs.worker import Worker
from ai_seller_core.main import JsonBodyLimitMiddleware
from ai_seller_core.persistence.access_policy import AccountRole, Principal, missing_scopes
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogImportStaging,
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


def test_catalog_validation_end_to_end(tmp_path, caplog):
    async def verify():
        cfg = Settings().model_copy(
            update={
                "catalog_upload_storage_root": str(tmp_path / "private"),
                "catalog_parse_batch_rows": 2,
                "catalog_import_starts_per_hour": 100,
            }
        )
        schema = "test_catalog_validation_" + uuid4().hex
        engine = create_async_engine(
            cfg.database_url.get_secret_value(),
            connect_args={"server_settings": {"search_path": schema}},
        )
        factory = async_sessionmaker(engine, expire_on_commit=False)
        migration = Config(str(Path(__file__).resolve().parents[1] / "alembic.ini"))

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

                columns = {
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
                data = (
                    header + "001;Parent;1 234,50;0,125;rub;000123;;red\n"
                    "002;Variant;100,00;2;RUB;00124;001;blue\n"
                    "003;token=supplier-secret;NaN;1;RUB;000125;;\n"
                    "010;First;10;1;RUB;010;;\n011;Missing;12;1;RUB;011;999;\n"
                    "020;Self;12;1;RUB;020;020;\n030;Cycle;12;1;RUB;030;031;\n031;Cycle;12;1;RUB;031;030;\n"
                ).encode()
                second = (
                    header + "001;Parent;1 234,5000;0,125;RUB;000123;;red\n"
                    "002;Variant;101;2;RUB;00124;001;blue\n"
                ).encode()
                iid = await ready([("main.csv", data), ("=2+2.csv", second)], columns)
                async with factory() as db, db.begin():
                    product = Product(
                        project_id=project,
                        source_id=sources[(project, "csv")].id,
                        external_id="retained",
                        name="Existing",
                        price=Decimal("9.99"),
                        currency="RUB",
                        stock=7,
                        status="active",
                    )
                    db.add(product)
                path, started = await start(iid, key="first-start")
                assert started.status_code == 202, started.text
                replay = await client.post(
                    path + "/start",
                    json={"confirm_empty_snapshot": False},
                    headers={"If-Match": '"1"', "Idempotency-Key": "first-start"},
                )
                assert replay.status_code == 202 and replay.json() == started.json()
                assert (await client.get(path + "/errors/export")).status_code == 409
                busy = await ready(
                    [("other.csv", b"id;name\n1;Phone\n")], {"external_id": 1, "name": 2}
                )
                _, blocked = await start(busy)
                assert blocked.status_code == 409
                await execute_parser(started.json()["operation_id"])
                report = await client.get(path)
                assert report.status_code == 200, report.text
                result = report.json()
                assert result["status"] == "validated" and result["stage"] == "validated", result
                assert result["statistics"]["read"] == 10 and result["statistics"]["valid"] == 2, (
                    result
                )
                assert (
                    result["statistics"]["duplicates"] == 1
                    and result["statistics"]["rejected"] == 7
                ), result
                assert result["error_count"] == 7 and not result["finalization_ready"]
                assert (
                    result["completeness"]["source_read_complete"]
                    and not result["completeness"]["structural_error"]
                )
                assert (
                    not result["completeness"]["deactivation_safe"]
                    and result["completed_at"] is None
                )
                async with factory() as db, db.begin():
                    staged = await db.scalar(
                        select(CatalogImportStaging).where(
                            CatalogImportStaging.import_id == iid,
                            CatalogImportStaging.external_id == "001",
                            CatalogImportStaging.status == "valid",
                        )
                    )
                    assert (
                        staged.normalized["sku"] == "000123"
                        and staged.normalized["price"] == "1234.5"
                    )
                    assert staged.normalized["stock"] == "0.125" and staged.normalized[
                        "attributes"
                    ] == {"color": "red"}
                    assert await db.scalar(select(func.count()).select_from(Product)) == 1
                    unchanged = await db.get(Product, product.id)
                    assert unchanged.status == "active" and unchanged.price == Decimal("9.99")
                errors = []
                cursor = None
                while True:
                    page = await client.get(
                        path + "/errors",
                        params={"limit": 2, **({"cursor": cursor} if cursor else {})},
                    )
                    assert page.status_code == 200, page.text
                    errors += page.json()["items"]
                    cursor = page.json()["next_cursor"]
                    if not cursor:
                        break
                assert len(errors) == 7 and all(e["blocks_snapshot"] for e in errors)
                assert "supplier-secret" not in str(errors)
                export = await client.get(path + "/errors/export")
                assert export.status_code == 200, export.text
                records = list(csv.DictReader(io.StringIO(export.content.decode("utf-8-sig"))))
                assert len(records) == 7 and any(r["filename"] == "'=2+2.csv" for r in records)
                assert "supplier-secret" not in export.text
                assert (
                    await client.get(path.replace(project, other) + "/errors")
                ).status_code == 404
                old_cursor = (await client.get(path + "/errors", params={"limit": 1})).json()[
                    "next_cursor"
                ]
                _, again = await start(iid)
                assert again.status_code == 202, again.text
                await execute_parser(again.json()["operation_id"])
                assert (
                    await client.get(path + "/errors", params={"cursor": old_cursor})
                ).status_code == 409
                assert (await client.get(path)).json()["statistics"]["read"] == 10

                # Validated staging is a new schema state and cannot silently be downgraded away.
                async with engine.begin() as connection:
                    with pytest.raises(DBAPIError, match="must be drained"):
                        async with connection.begin_nested():

                            def downgrade(c):
                                migration.attributes["connection"] = c
                                command.downgrade(migration, "20270103_catalog_step1")

                            await connection.run_sync(downgrade)

                # Blank snapshot requires explicit confirmation after the asynchronous scan.
                empty = await ready([("empty.csv", b"id;name\n")], {"external_id": 1, "name": 2})
                epath, op = await start(empty)
                assert op.status_code == 202
                await execute_parser(op.json()["operation_id"])
                status = (await client.get(epath)).json()
                assert (
                    status["validation_status"] == "requires_confirmation"
                    and not status["finalization_ready"]
                )
                _, op = await start(empty, confirmation=True)
                assert op.status_code == 202
                await execute_parser(op.json()["operation_id"])
                assert (await client.get(epath)).json()["finalization_ready"]

                # Structural failure is not a successful partial snapshot.
                broken = await ready(
                    [("bad.csv", b'id;name\n1;"unterminated')], {"external_id": 1, "name": 2}
                )
                bpath, op = await start(broken)
                assert op.status_code == 202
                await execute_parser(op.json()["operation_id"])
                status = (await client.get(bpath)).json()
                assert status["status"] == "failed" and status["completeness"]["structural_error"]
                assert (
                    not status["completeness"]["source_read_complete"]
                    and not status["finalization_ready"]
                )

                # Row overflow is explicit and retains only committed, bounded staging batches.
                small = cfg.model_copy(update={"catalog_upload_rows": 3})
                app.state.settings = small
                small_worker = Worker(
                    queue="catalog_import",
                    worker_id="small",
                    settings=small,
                    session_factory=factory,
                    handlers=build_catalog_upload_handlers(session_factory=factory, settings=small),
                )
                limited = await ready(
                    [("limited.csv", b"id;name\n1;One\n2;Two\n3;Three\n4;Four\n")],
                    {"external_id": 1, "name": 2},
                )
                lpath, op = await start(limited)
                assert op.status_code == 202
                await execute_parser(op.json()["operation_id"], small_worker)
                status = (await client.get(lpath)).json()
                assert (
                    status["status"] == "failed" and status["error_code"] == "row_limit_exceeded"
                ), status
                assert status["statistics"]["read"] == 3
                app.state.settings = cfg

                # A cancelled pending parse cannot write staging or publish products.
                cancelled = await ready(
                    [("cancel.csv", b"id;name\n1;One\n")], {"external_id": 1, "name": 2}
                )
                cpath, op = await start(cancelled)
                state = await client.get(cpath)
                cancel_op = await client.post(
                    cpath + "/cancel",
                    json={},
                    headers={"If-Match": state.headers["etag"], "Idempotency-Key": "cancel-parser"},
                )
                assert cancel_op.status_code == 202, cancel_op.text
                await execute_parser(op.json()["operation_id"])
                await run_job(cancel_op.json()["operation_id"])
                assert (await client.get(cpath)).json()["status"] == "cancelled"
                async with factory() as db, db.begin():
                    assert (
                        await db.scalar(
                            select(func.count())
                            .select_from(CatalogImportStaging)
                            .where(CatalogImportStaging.import_id == cancelled)
                        )
                        == 0
                    )

                # Real lease reclamation fences an old worker before it can reset staging.
                retry = await ready(
                    [("retry.csv", b"id;name\n1;One\n2;Two\n")], {"external_id": 1, "name": 2}
                )
                rpath, op = await start(retry)
                stale_job = await parse_worker._claim()
                assert stale_job.id == op.json()["operation_id"]
                async with factory() as db, db.begin():
                    await db.execute(
                        update(BackgroundJob)
                        .where(BackgroundJob.id == stale_job.id)
                        .values(lease_until=datetime.now(UTC) - timedelta(seconds=1))
                    )
                second_worker = Worker(
                    queue="catalog_import",
                    worker_id="parser-two",
                    settings=cfg,
                    session_factory=factory,
                    handlers=build_catalog_upload_handlers(session_factory=factory, settings=cfg),
                )
                fresh = await second_worker._claim()
                assert fresh.id == stale_job.id and fresh.attempts == 2
                await parse_worker._execute(stale_job)
                await second_worker._execute(fresh)
                status = (await client.get(rpath)).json()
                assert status["status"] == "validated" and status["statistics"]["read"] == 2, status

                # Numeric formatting preserves zeros; only explicitly selected sheets are imported.
                book = Workbook()
                sheet = book.active
                sheet.title = "Products"
                sheet.append(["id", "name", "price", "currency", "sku", "stock", "until"])
                sheet.append([7, "Phone", 12.125, "RUB", 8, 0.25, datetime(2026, 12, 30, 12)])
                sheet["A2"].number_format = "0000"
                sheet["E2"].number_format = "000000"
                sheet.append([8, "=1+1", 10, "RUB", 9, 1, None])
                hidden = book.create_sheet("Hidden")
                hidden.sheet_state = "hidden"
                hidden.append(["not", "imported"])
                file = tmp_path / "source.xlsx"
                book.save(file)
                xcols = {
                    "external_id": 1,
                    "name": 2,
                    "price": 3,
                    "currency": 4,
                    "sku": 5,
                    "stock": 6,
                    "price_valid_until": 7,
                }
                xi = await ready(
                    [("sheet.xlsx", file.read_bytes())],
                    xcols,
                    target=other,
                    fmt="xlsx",
                    mode="patch",
                )
                xpath, op = await start(xi, target=other)
                assert op.status_code == 202, op.text
                await execute_parser(op.json()["operation_id"])
                status = (await client.get(xpath)).json()
                assert status["status"] == "validated" and status["statistics"]["read"] == 2, status
                assert status["statistics"]["valid"] == 1 and status["statistics"]["rejected"] == 1
                assert (
                    status["finalization_ready"] and not status["completeness"]["deactivation_safe"]
                )
                async with factory() as db, db.begin():
                    staged = await db.scalar(
                        select(CatalogImportStaging).where(
                            CatalogImportStaging.import_id == xi,
                            CatalogImportStaging.status == "valid",
                        )
                    )
                    assert staged.external_id == "0007" and staged.normalized["sku"] == "000008"
                    assert staged.normalized["price_valid_until"].endswith("+04:00")
                assert (await client.get(xpath + "/errors")).json()["items"][0][
                    "code"
                ] == "formula_not_allowed"

                # Cancellation remains usable while progress batches update their counters.
                running = await ready(
                    [
                        (
                            "running.csv",
                            b"id;name\n" + b"".join(f"{i};Phone\n".encode() for i in range(100)),
                        )
                    ],
                    {"external_id": 1, "name": 2},
                )
                running_path, op = await start(running)
                job = await parse_worker._claim()
                assert job.id == op.json()["operation_id"]
                task = asyncio.create_task(parse_worker._execute(job))
                try:
                    for _ in range(100):
                        current_report = await client.get(running_path)
                        if current_report.json()["progress"]["processed"] >= 2:
                            break
                        await asyncio.sleep(0.02)
                    assert current_report.json()["status"] == "processing"
                    stopped = await client.post(
                        running_path + "/cancel",
                        json={},
                        headers={
                            "If-Match": current_report.headers["etag"],
                            "Idempotency-Key": "cancel-running",
                        },
                    )
                    assert stopped.status_code == 202, stopped.text
                    await task
                    await run_job(stopped.json()["operation_id"])
                finally:
                    if not task.done():
                        task.cancel()
                        await asyncio.gather(task, return_exceptions=True)
                assert (await client.get(running_path)).json()["status"] == "cancelled"
                async with factory() as db, db.begin():
                    assert (
                        await db.scalar(
                            select(func.count())
                            .select_from(CatalogImportStaging)
                            .where(CatalogImportStaging.import_id == running)
                        )
                        == 0
                    )

                # Changing mapping invalidates the previous result, then reparses safely.
                fix = await ready(
                    [("fix.csv", b"id;name;price\n001;Phone;1.25\n")],
                    {"external_id": 1, "name": 2, "price": 3},
                )
                fixpath, op = await start(fix)
                await execute_parser(op.json()["operation_id"])
                state = await client.get(fixpath)
                assert state.json()["validation_status"] == "has_errors"
                corrected = await client.patch(
                    fixpath + "/mapping",
                    json={
                        "source_revision": 1,
                        "mapping": {
                            "decimal_separator": ".",
                            "default_currency": "RUB",
                            "files": [
                                {
                                    "file_key": "file0",
                                    "columns": {"external_id": 1, "name": 2, "price": 3},
                                }
                            ],
                        },
                    },
                    headers={
                        "If-Match": state.headers["etag"],
                        "Idempotency-Key": "correct-mapping",
                    },
                )
                assert corrected.status_code == 200, corrected.text
                assert (
                    corrected.json()["status"] == "ready"
                    and not corrected.json()["finalization_ready"]
                )
                _, op = await start(fix)
                await execute_parser(op.json()["operation_id"])
                assert (await client.get(fixpath)).json()["finalization_ready"]
                app.state.settings = cfg.model_copy(update={"catalog_import_starts_per_hour": 1})
                _, limited = await start(fix)
                assert limited.status_code == 429, limited.text
                app.state.settings = cfg
                async with factory() as db, db.begin():
                    assert await db.scalar(select(func.count()).select_from(Product)) == 1

                # A real SQL failure must retry without logging normalized supplier values.
                fault = await ready(
                    [("fault.csv", b"id;name\n1;token=staging-secret\n")],
                    {"external_id": 1, "name": 2},
                )
                faultpath, op = await start(fault)
                assert op.status_code == 202, op.text
                async with factory() as db, db.begin():
                    await db.execute(
                        text(
                            "ALTER TABLE catalog_import_staging ADD CONSTRAINT "
                            "test_reject_valid CHECK (status <> 'valid') NOT VALID"
                        )
                    )
                job = await parse_worker._claim()
                assert job.id == op.json()["operation_id"]
                await parse_worker._execute(job)
                assert "staging-secret" not in caplog.text
                async with factory() as db, db.begin():
                    failed = await db.get(BackgroundJob, job.id)
                    assert failed.status == "retrying" and "staging-secret" not in failed.last_error
                    await db.execute(
                        text("ALTER TABLE catalog_import_staging DROP CONSTRAINT test_reject_valid")
                    )
                    failed.available_at = datetime.now(UTC)
                await execute_parser(job.id)
                assert (await client.get(faultpath)).json()["statistics"]["read"] == 1

        finally:
            async with engine.begin() as connection:
                await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await engine.dispose()

    asyncio.run(verify())
