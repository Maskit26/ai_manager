import asyncio
from copy import deepcopy
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import func, select, text
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.core.config import Settings
from ai_seller_core.dialog.session_service import close_session, open_or_resume_session
from ai_seller_core.dialog.settings import DEFAULT_DIALOG_SETTINGS
from ai_seller_core.jobs import inbox_handler
from ai_seller_core.jobs.development_handlers import ApiEventDecoder, IdentityMessageSanitizer
from ai_seller_core.jobs.inbox import ingest_channel_event
from ai_seller_core.persistence.customer_service import (
    CustomerIdentityMismatch,
    CustomerLimitExceeded,
    bind_session_customer,
    resolve_customer_identity,
    resolve_inbound_customer,
)
from ai_seller_core.persistence.models import (
    Account,
    Agent,
    AgentRelease,
    Channel,
    Customer,
    CustomerIdentity,
    DialogSession,
    InboxEvent,
    OutboxMessage,
    Project,
    ProjectDialogSettings,
    new_id,
)

ROOT = Path(__file__).resolve().parents[1]


def test_customer_identity_postgresql(monkeypatch) -> None:
    settings = Settings()
    assert settings.app_env == "production"
    database_url = settings.database_url.get_secret_value()

    async def verify() -> None:
        schema = f"customer_identity_{uuid4().hex}"
        engine = create_async_engine(
            database_url,
            pool_size=8,
            max_overflow=0,
            connect_args={
                "server_settings": {
                    "search_path": schema,
                    "application_name": "customer-identity-live",
                    "lock_timeout": "15000",
                    "statement_timeout": "60000",
                }
            },
        )
        factory = async_sessionmaker(engine, expire_on_commit=False)
        schema_created = False

        async def migrate(target: str, *, downgrade: bool = False) -> None:
            async with engine.begin() as connection:

                def apply(sync_connection) -> None:
                    # Preserve pytest's log capture and existing logger state.
                    # An injected connection needs no ini logging configuration.
                    config = Config()
                    config.set_main_option("script_location", str(ROOT / "migrations"))
                    config.attributes["connection"] = sync_connection
                    if downgrade:
                        command.downgrade(config, target)
                    else:
                        command.upgrade(config, target)

                await connection.run_sync(apply)

        async def resolve(project_id: str, sender: str) -> str:
            async with factory() as db, db.begin():
                customer = await resolve_inbound_customer(
                    db,
                    project_id=project_id,
                    channel_id="max-channel",
                    external_customer_id=f"max:{sender}",
                    external_chat_id=f"max:dialog:{sender}",
                )
                return customer.id

        try:
            async with engine.begin() as connection:
                await connection.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
            schema_created = True
            await migrate("head")
            async with factory() as db, db.begin():
                accounts = [Account(status="active"), Account(status="active")]
                db.add_all(accounts)
                await db.flush()
                projects = [
                    Project(
                        id=new_id(),
                        account_id=account.id,
                        locale="ru",
                        timezone="Europe/Samara",
                        settings={"unrelated": {"preserved": True}},
                        status="active",
                    )
                    for account in accounts
                ]
                db.add_all(projects)
                await db.flush()
                project_a, project_b = [project.id for project in projects]
                db.add_all(
                    Channel(project_id=project.id, channel_id="max-channel", provider="max")
                    for project in projects
                )
                for project in projects:
                    dialog_settings = deepcopy(DEFAULT_DIALOG_SETTINGS)
                    dialog_settings["schedule"]["enabled"] = False
                    dialog_settings["inbound_buffer"]["enabled"] = False
                    dialog_settings["outbound_splitting"]["interrupt_on_customer_message"] = False
                    db.add(
                        ProjectDialogSettings(
                            project_id=project.id, revision=1, settings=dialog_settings
                        )
                    )

            # Different events/transactions for one known sender still create one card.
            same_sender = await asyncio.gather(*(resolve(project_a, "101") for _ in range(8)))
            assert len(set(same_sender)) == 1
            customer_a = same_sender[0]
            customer_b = await resolve(project_b, "101")
            assert customer_b != customer_a
            async with factory() as db, db.begin():
                customers = (await db.scalars(select(Customer))).all()
                assert len(customers) == 2
                assert all(customer.profile == {} for customer in customers)
                assert all(customer.consent_status == "pending" for customer in customers)
                assert all(customer.consent_version is None for customer in customers)
                identities = (await db.scalars(select(CustomerIdentity))).all()
                assert all(identity.verification_status == "unverified" for identity in identities)
                assert all(identity.verified_at is None for identity in identities)

                # Matching contacts never merge two independently identified buyers.
                card = await db.get(Customer, customer_a)
                card.profile = {"name": "Shared", "phone": "+79990000000", "email": None}
            independent = await resolve(project_a, "102")
            assert independent != customer_a
            async with factory() as db, db.begin():
                other = await db.get(Customer, independent)
                other.profile = {"name": "Shared", "phone": "+79990000000", "email": None}
            assert await resolve(project_a, "101") == customer_a
            assert await resolve(project_a, "102") == independent

            # Known identities remain usable at the hard limit. Filling incomplete
            # profiles also consumes capacity; closing dialogs does not release it.
            async with factory() as db, db.begin():
                db.add_all(Customer(project_id=project_a, profile={}) for _ in range(47))

            async def compete(sender: str) -> str | None:
                try:
                    return await resolve(project_a, sender)
                except CustomerLimitExceeded:
                    return None

            last_slot = await asyncio.gather(compete("201"), compete("202"))
            assert sum(result is not None for result in last_slot) == 1
            assert await resolve(project_a, "101") == customer_a
            async with factory() as db, db.begin():
                assert (
                    await db.scalar(
                        select(func.count())
                        .select_from(Customer)
                        .where(Customer.project_id == project_a)
                    )
                    == 50
                )
                with pytest.raises(CustomerLimitExceeded):
                    await resolve_customer_identity(
                        db, project_id=project_a, channel_type="telegram", external_user_id="101"
                    )
                project = await db.get(Project, project_a)
                assert project.settings["unrelated"] == {"preserved": True}
                assert project.settings["customer_capacity"]["revision"] == 4
                assert (
                    await db.scalar(
                        select(func.count())
                        .select_from(CustomerIdentity)
                        .where(CustomerIdentity.project_id == project_a)
                    )
                    == 3
                )

            # Transaction ownership includes quota, card and identity: a failed
            # caller transaction cannot consume a slot or manufacture consent.
            with pytest.raises(RuntimeError, match="rollback test"):
                async with factory() as db, db.begin():
                    await resolve_inbound_customer(
                        db,
                        project_id=project_b,
                        channel_id="max-channel",
                        external_customer_id="max:301",
                        external_chat_id="max:dialog:301",
                    )
                    raise RuntimeError("rollback test")
            async with factory() as db, db.begin():
                assert (
                    await db.scalar(
                        select(func.count())
                        .select_from(Customer)
                        .where(Customer.project_id == project_b)
                    )
                    == 1
                )
                with pytest.raises(CustomerIdentityMismatch):
                    await resolve_inbound_customer(
                        db,
                        project_id=project_b,
                        channel_id="max-channel",
                        external_customer_id="telegram:101",
                        external_chat_id="max:dialog:101",
                    )
                with pytest.raises(LookupError):
                    await resolve_inbound_customer(
                        db,
                        project_id=project_b,
                        channel_id="foreign-channel",
                        external_customer_id="max:101",
                        external_chat_id="max:dialog:101",
                    )

            # The migration round-trip is performed only in this owned schema.
            async with factory() as db, db.begin():
                for project_id in (project_a, project_b):
                    agent = Agent(project_id=project_id, status="active")
                    db.add(agent)
                    await db.flush()
                    release = AgentRelease(
                        project_id=project_id,
                        agent_id=agent.id,
                        version=1,
                        snapshot={
                            "scenario_graph": {"schema_version": 1, "groups": [], "scenarios": []}
                        },
                    )
                    db.add(release)
                    await db.flush()
                    agent.active_release_id = release.id

            async with factory() as db, db.begin():
                context = await open_or_resume_session(
                    db,
                    project_id=project_a,
                    channel_id="max-channel",
                    customer_id="max:101",
                    external_chat_id="max:dialog:901",
                    worker_id="identity-test",
                    lease_seconds=60,
                )
                assert context is not None
                dialog_id = context.session_id
                dialog = await db.get(DialogSession, dialog_id)
                card = await db.get(Customer, customer_a)
                bind_session_customer(dialog, customer=card, external_customer_id="max:101")
                await close_session(
                    db, lease=context.lease, reason="manual", closed_by="identity-test"
                )

            async with factory() as db, db.begin():
                context = await open_or_resume_session(
                    db,
                    project_id=project_a,
                    channel_id="max-channel",
                    customer_id="max:101",
                    external_chat_id="max:dialog:901",
                    worker_id="identity-test",
                    lease_seconds=60,
                )
                assert context is not None and context.session_id == dialog_id
                dialog = await db.get(DialogSession, dialog_id)
                assert dialog.customer_id == "max:101"
                assert dialog.customer_record_id == customer_a
                assert dialog.reopen_count == 1
                own_card = await db.get(Customer, customer_a)
                other_card = await db.get(Customer, customer_b)
                with pytest.raises(CustomerIdentityMismatch):
                    bind_session_customer(
                        dialog, customer=other_card, external_customer_id="max:101"
                    )
                with pytest.raises(CustomerIdentityMismatch):
                    bind_session_customer(dialog, customer=own_card, external_customer_id="max:102")

            with pytest.raises(IntegrityError):
                async with factory() as db, db.begin():
                    dialog = await db.get(DialogSession, dialog_id)
                    dialog.customer_record_id = customer_b
                    await db.flush()

            # A pre-existing unknown sender remains unbound after upgrade: no
            # invented card, contacts, consent or verification from old history.
            async with factory() as db, db.begin():
                release_id = await db.scalar(
                    select(AgentRelease.id).where(AgentRelease.project_id == project_b)
                )
                unknown_dialog = DialogSession(
                    id=new_id(),
                    project_id=project_b,
                    channel_id="max-channel",
                    customer_id="max:555",
                    external_chat_id="max:dialog:955",
                    release_id=release_id,
                )
                db.add(unknown_dialog)
                await db.flush()
                unknown_id = unknown_dialog.id
            await migrate("20270114_test_chat_cursor", downgrade=True)
            await migrate("head")
            # Clear prepared statement caches after DDL on pooled connections.
            await engine.dispose()
            async with factory() as db, db.begin():
                dialog = await db.get(DialogSession, dialog_id)
                assert dialog.customer_record_id == customer_a
                unknown = await db.get(DialogSession, unknown_id)
                assert unknown.customer_record_id is None
                assert (
                    await db.scalar(
                        select(func.count())
                        .select_from(Customer)
                        .where(Customer.project_id == project_b)
                    )
                    == 1
                )
                known = await db.get(Customer, customer_a)
                assert known.consent_status == "pending" and known.consent_version is None

            # Run the production Inbox pipeline with the real resolver, projection,
            # leases and Outbox. The failing factory proves that quota replies do
            # not construct an AI runtime; no provider calls are made in this test.
            monkeypatch.setattr(inbox_handler, "SessionFactory", factory)
            runtime_attempts = []

            def unavailable_runtime(*args):
                runtime_attempts.append(args[0])
                raise RuntimeError("simulated runtime unavailable")

            handler = inbox_handler.build_inbound_event_handler(
                worker_id="customer-identity-live",
                decoder=ApiEventDecoder(),
                sanitizer=IdentityMessageSanitizer(),
                runtime_for_project=unavailable_runtime,
                lease_seconds=60,
            )

            async def accept_message(sender: str, chat: str | None = None) -> str:
                provider_event_id = str(uuid4())
                async with factory() as db, db.begin():
                    await ingest_channel_event(
                        db,
                        project_id=project_b,
                        channel_id="max-channel",
                        provider_event_id=provider_event_id,
                        event_type="message",
                        normalized_event={
                            "customer_id": f"max:{sender}",
                            "external_chat_id": f"max:dialog:{chat or sender}",
                            "external_message_id": provider_event_id,
                            "text": "Hello",
                        },
                        correlation_id=str(uuid4()),
                    )
                    return await db.scalar(
                        select(InboxEvent.id).where(
                            InboxEvent.provider_event_id == provider_event_id
                        )
                    )

            async with factory() as db, db.begin():
                db.add_all(Customer(project_id=project_b, profile={}) for _ in range(48))
            accepted_id = await accept_message("401")
            accepted_payload = {"inbox_event_id": accepted_id, "project_id": project_b}
            for _ in range(2):
                with pytest.raises(RuntimeError, match="simulated runtime unavailable"):
                    await handler(accepted_payload)
            assert len(runtime_attempts) == 2
            async with factory() as db, db.begin():
                accepted = await db.get(InboxEvent, accepted_id)
                assert accepted.status == "received"
                dialog = await db.get(DialogSession, accepted.session_id)
                assert dialog.customer_id == "max:401"
                assert dialog.customer_record_id is not None
                assert (
                    await db.scalar(
                        select(func.count())
                        .select_from(Customer)
                        .where(Customer.project_id == project_b)
                    )
                    == 50
                )

            quota_event_id = await accept_message("402")
            quota_payload = {"inbox_event_id": quota_event_id, "project_id": project_b}
            await handler(quota_payload)
            await handler(quota_payload)
            assert len(runtime_attempts) == 2
            async with factory() as db, db.begin():
                quota_event = await db.get(InboxEvent, quota_event_id)
                assert quota_event.status == "processed"
                assert quota_event.last_error == "customer_limit_exceeded"
                quota_dialog = await db.get(DialogSession, quota_event.session_id)
                assert quota_dialog.customer_record_id is None
                assert await db.scalar(select(func.count()).select_from(OutboxMessage)) == 1
                assert (
                    await db.scalar(
                        select(func.count())
                        .select_from(Customer)
                        .where(Customer.project_id == project_b)
                    )
                    == 50
                )

            wrong_sender = await accept_message("403", chat="401")
            await handler({"inbox_event_id": wrong_sender, "project_id": project_b})
            assert len(runtime_attempts) == 2
            async with factory() as db, db.begin():
                rejected = await db.get(InboxEvent, wrong_sender)
                assert rejected.status == "failed"
                assert rejected.last_error == "customer_identity_mismatch"

            # Another worker may already own a buffered sibling. Do not wait on
            # its Inbox lock while holding the project/session locks, and do not
            # mark the other worker's event processed.
            async with factory() as db, db.begin():
                buffered_settings = deepcopy(DEFAULT_DIALOG_SETTINGS)
                buffered_settings["schedule"]["enabled"] = False
                buffered_settings["inbound_buffer"]["enabled"] = True
                buffered_settings["outbound_splitting"]["interrupt_on_customer_message"] = False
                db.add(
                    ProjectDialogSettings(
                        project_id=project_b, revision=2, settings=buffered_settings
                    )
                )
            first_buffered = await accept_message("404")
            owned_sibling = await accept_message("404")
            async with factory() as owner, owner.begin():
                await owner.scalar(
                    select(InboxEvent).where(InboxEvent.id == owned_sibling).with_for_update()
                )
                await asyncio.wait_for(
                    handler({"inbox_event_id": first_buffered, "project_id": project_b}), timeout=30
                )
                async with factory() as db, db.begin():
                    first_event = await db.get(InboxEvent, first_buffered)
                    second_event = await db.get(InboxEvent, owned_sibling)
                    assert first_event.status == "processed"
                    assert second_event.status == "queued"
            assert len(runtime_attempts) == 2
        finally:
            if schema_created:
                async with engine.begin() as connection:
                    await connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
            await engine.dispose()

    asyncio.run(verify())
