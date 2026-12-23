"""Shared background queues: real leases, fairness, bounded execution and maintenance."""

import asyncio
from contextlib import asynccontextmanager, contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import insert, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.core.config import Settings
from ai_seller_core.dialog.provider_errors import (
    LLMProviderModelUnavailableError,
    LLMProviderTemporaryError,
)
from ai_seller_core.dialog.provider_service import ProviderConfigurationError
from ai_seller_core.jobs import cli
from ai_seller_core.jobs.context import job_execution
from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.jobs.worker import Worker
from ai_seller_core.persistence.models import Account, BackgroundJob, Project


def test_shared_background_worker_server_database(tmp_path, monkeypatch):
    async def verify():
        cfg = Settings().model_copy(
            update={
                "catalog_upload_storage_root": str(tmp_path / "private"),
                "job_poll_interval_seconds": 0.02,
                "background_worker_concurrency": 2,
            }
        )
        schema = "test_background_" + uuid4().hex
        engine = create_async_engine(
            cfg.database_url.get_secret_value(),
            connect_args={
                "timeout": 8,
                "command_timeout": 30,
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

        try:
            async with engine.begin() as conn:
                await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
                await conn.run_sync(upgrade)
            account, project = str(uuid4()), str(uuid4())
            async with factory() as db, db.begin():
                await db.execute(insert(Account).values(id=account, status="active"))
                await db.execute(
                    insert(Project).values(
                        id=project,
                        account_id=account,
                        status="active",
                        locale="ru",
                        timezone="Europe/Samara",
                        settings={},
                    )
                )

            async def enqueue(queue):
                async with factory() as db, db.begin():
                    return await enqueue_job(
                        db,
                        project_id=project,
                        queue=queue,
                        kind="background_test",
                        payload={},
                        idempotency_key=str(uuid4()),
                        correlation_id=str(uuid4()),
                        available_at=datetime.now(UTC) - timedelta(days=1),
                    )

            async def noop(_payload):
                assert job_execution.get() is not None

            workers = [
                Worker(
                    queue="background",
                    queues=cli.BACKGROUND_QUEUES,
                    handlers={"background_test": noop},
                    worker_id=f"bg-{i}",
                    settings=cfg,
                    session_factory=factory,
                )
                for i in range(2)
            ]
            # Permanent configuration failures finish on the first attempt; catalog
            # outages keep the normal retry path, using real persisted job leases.
            for failure in (
                LLMProviderModelUnavailableError("retired-model"),
                ProviderConfigurationError("Missing context window"),
                LLMProviderTemporaryError("Catalog temporarily unavailable"),
            ):

                async def fail(_payload, error=failure):
                    raise error

                failure_worker = Worker(
                    queue="background",
                    handlers={"background_test": fail},
                    worker_id="failure-check",
                    settings=cfg,
                    session_factory=factory,
                )
                failed_job = await enqueue("background")
                await failure_worker._execute(await failure_worker._claim())
                async with factory() as db, db.begin():
                    persisted = await db.get(BackgroundJob, failed_job.id)
                    assert persisted.attempts == 1
                    assert persisted.last_error == str(failure)
                    if getattr(failure, "retryable", True) is False:
                        assert persisted.status == "dead_letter"
                    else:
                        assert persisted.status == "retrying"
                        assert persisted.available_at > datetime.now(UTC)
                    persisted.status = "completed"

            # A busy upload queue cannot starve the other four background queues.
            for _ in range(8):
                await enqueue("catalog_upload")
            for queue in cli.BACKGROUND_QUEUES[1:]:
                await enqueue(queue)
            inbound, outbound = await enqueue("inbound_dialog"), await enqueue("outbound_delivery")
            claimed_queues = []
            for _ in cli.BACKGROUND_QUEUES:
                job = await workers[0]._claim()
                claimed_queues.append(job.queue)
                await workers[0]._execute(job)
            assert tuple(claimed_queues) == cli.BACKGROUND_QUEUES
            claims = await asyncio.gather(*(worker._claim() for worker in workers))
            assert claims[0].id != claims[1].id
            for worker, job in zip(workers, claims, strict=True):
                await worker._execute(job)

            # The same reclaim path/attempt fencing works with a multi-queue consumer.
            expired = await enqueue("catalog_reindex")
            async with factory() as db, db.begin():
                await db.execute(
                    update(BackgroundJob)
                    .where(BackgroundJob.id == expired.id)
                    .values(
                        status="processing",
                        lease_owner="lost-owner",
                        attempts=1,
                        lease_until=datetime.now(UTC) - timedelta(seconds=1),
                    )
                )
            reclaim = await workers[0]._claim()
            assert reclaim.id == expired.id and reclaim.attempts == 2
            await workers[0]._execute(reclaim)

            async with factory() as db, db.begin():
                await db.execute(
                    update(BackgroundJob)
                    .where(
                        BackgroundJob.queue.in_(cli.BACKGROUND_QUEUES),
                    )
                    .values(status="completed", lease_owner=None, lease_until=None)
                )
            for queue in cli.BACKGROUND_QUEUES[:4]:
                await enqueue(queue)

            # Exercise the actual CLI orchestration with one shared pool/maintenance loop.
            stop, first_two, release = asyncio.Event(), asyncio.Event(), asyncio.Event()
            running, peak, started, completed = 0, 0, 0, 0

            async def handler(_payload):
                nonlocal running, peak, started, completed
                assert job_execution.get() is not None
                running += 1
                peak = max(peak, running)
                started += 1
                if started == 2:
                    first_two.set()
                try:
                    await release.wait()
                finally:
                    running -= 1
                completed += 1
                if completed == 4:
                    stop.set()

            @contextmanager
            def signals(event):
                nonlocal stop
                stop = event
                yield

            @asynccontextmanager
            async def lifespan(_settings):
                yield

            @asynccontextmanager
            async def search(_settings):
                yield None

            monkeypatch.setattr(cli, "_shutdown_signals", signals)
            monkeypatch.setattr(cli, "database_lifespan", lifespan)
            monkeypatch.setattr(cli, "search_index_lifespan", search)
            monkeypatch.setattr(cli, "get_session_factory", lambda: factory)
            monkeypatch.setattr(cli, "build_handlers", lambda **_: {"background_test": handler})
            task = asyncio.create_task(
                cli._run_worker(
                    queue="background",
                    worker_id="shared",
                    settings=cfg,
                    background=True,
                )
            )
            try:
                await asyncio.wait_for(first_two.wait(), timeout=10)
                await asyncio.sleep(0.1)
                assert peak == started == 2
                release.set()
                await asyncio.wait_for(task, timeout=10)
            finally:
                stop.set()
                release.set()
                if not task.done():
                    task.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await task
            assert completed == 4 and peak == 2
            async with factory() as db:
                assert (await db.get(BackgroundJob, inbound.id)).status == "pending"
                assert (await db.get(BackgroundJob, outbound.id)).status == "pending"

            # TaskGroup cancellation must also await cancellation of the executing handler.
            entered, cancelled = asyncio.Event(), asyncio.Event()

            async def cancellable(_payload):
                entered.set()
                try:
                    await asyncio.Event().wait()
                finally:
                    cancelled.set()

            await enqueue("catalog_upload")
            cancel_worker = Worker(
                queue="background",
                queues=cli.BACKGROUND_QUEUES,
                handlers={"background_test": cancellable},
                settings=cfg,
                session_factory=factory,
                worker_id="cancel-test",
            )
            task = asyncio.create_task(cancel_worker._execute(await cancel_worker._claim()))
            await asyncio.wait_for(entered.wait(), timeout=5)
            task.cancel()
            with pytest.raises(asyncio.CancelledError):
                await task
            assert cancelled.is_set()
        finally:
            async with engine.begin() as conn:
                await conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await engine.dispose()

    asyncio.run(verify())


def test_maintenance_failure_does_not_skip_other_maintenance(monkeypatch):
    from ai_seller_core.jobs import catalog_upload_cleanup, project_deletion_scheduler

    async def verify():
        stop = asyncio.Event()
        calls = []

        async def broken(*_args):
            calls.append("upload")
            raise RuntimeError("test maintenance failure")

        async def healthy(*_args):
            calls.append("platform")
            stop.set()

        monkeypatch.setattr(catalog_upload_cleanup, "run_maintenance", broken)
        monkeypatch.setattr(project_deletion_scheduler, "run_maintenance", healthy)
        await asyncio.wait_for(
            cli._run_maintenance(
                stop,
                settings=Settings(),
                session_factory=None,
                search_index=None,
            ),
            timeout=2,
        )
        assert calls == ["upload", "platform"]

    asyncio.run(verify())
