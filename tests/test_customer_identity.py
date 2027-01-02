import asyncio
import json
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from alembic import command
from alembic.config import Config
from fastapi import FastAPI
from sqlalchemy import func, null, select, text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.api.auth import (
    InvalidAccessToken,
    create_access_token,
    create_buyer_token,
    verify_access_token,
    verify_buyer_token,
)
from ai_seller_core.api.error_handlers import register_exception_handlers
from ai_seller_core.api.v1.router import router
from ai_seller_core.core.config import Settings
from ai_seller_core.core.webhook_secrets import hash_webhook_secret
from ai_seller_core.dialog.llm_node_executor import ProviderLLMNodeExecutor
from ai_seller_core.dialog.runtime import ModelTurn
from ai_seller_core.dialog.session_service import close_session, open_or_resume_session
from ai_seller_core.dialog.settings import (
    DEFAULT_DIALOG_SETTINGS,
    BuyerContext,
    CollectionSettingsPatch,
)
from ai_seller_core.jobs import inbox_handler
from ai_seller_core.jobs.delivery import ChannelSenderRegistry, build_outbox_delivery_handler
from ai_seller_core.jobs.development_handlers import ApiEventDecoder, IdentityMessageSanitizer
from ai_seller_core.jobs.inbox import ingest_channel_event
from ai_seller_core.jobs.production_handlers import build_production_handlers
from ai_seller_core.jobs.worker import Worker
from ai_seller_core.persistence.access_policy import AccountRole, Principal
from ai_seller_core.persistence.application_models import Lead, LeadItem
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.billing_models import (
    CustomerCapacityPurchase,
    DancoinBalance,
    DancoinTransaction,
)
from ai_seller_core.persistence.catalog_models import (
    CustomerConsentVersion,
    CustomerContactCollection,
)
from ai_seller_core.persistence.customer_service import (
    CustomerCollectionError,
    CustomerIdentityMismatch,
    CustomerLimitExceeded,
    _collection_callback_action,
    accept_customer_collection_answer,
    bind_session_customer,
    customer_collection_ready,
    customer_collection_skipped,
    issue_collection_context,
    prepare_customer_collection_question,
    purchase_customer_capacity,
    resolve_customer_identity,
    resolve_inbound_customer,
    skip_customer_collection,
    submit_customer_collection,
    update_collection_settings,
)
from ai_seller_core.persistence.models import (
    Account,
    AccountMembership,
    Agent,
    AgentRelease,
    AuditLog,
    BackgroundJob,
    Channel,
    ChatMessage,
    Customer,
    CustomerIdentity,
    DialogOperatorAssignment,
    DialogSession,
    InboxEvent,
    OutboxMessage,
    Project,
    ProjectDialogSettings,
    ProjectOperator,
    User,
    UserIdentity,
    new_id,
)
from ai_seller_core.persistence.project_deletion import _delete_project_rows
from ai_seller_core.persistence.session_lease import release_session_lease

ROOT = Path(__file__).resolve().parents[1]


async def _claim_ready_job(worker: Worker) -> BackgroundJob | None:
    # Match the production worker's polling instead of assuming a freshly
    # committed server available_at is already due on the client's clock.
    for _ in range(50):
        job = await worker._claim()
        if job is not None:
            return job
        await asyncio.sleep(0.1)
    return None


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
                "timeout": 15,
                "command_timeout": 60,
                "server_settings": {
                    "search_path": schema,
                    "application_name": "customer-identity-live",
                    "lock_timeout": "15000",
                    "statement_timeout": "60000",
                },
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
                await handler(accepted_payload)
            assert len(runtime_attempts) == 0
            async with factory() as db, db.begin():
                accepted = await db.get(InboxEvent, accepted_id)
                assert accepted.status == "waiting_customer"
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
            assert len(runtime_attempts) == 0
            async with factory() as db, db.begin():
                quota_event = await db.get(InboxEvent, quota_event_id)
                assert quota_event.status == "processed"
                assert quota_event.last_error == "customer_limit_exceeded"
                quota_dialog = await db.get(DialogSession, quota_event.session_id)
                assert quota_dialog.customer_record_id is None
                assert await db.scalar(select(func.count()).select_from(OutboxMessage)) == 2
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
            assert len(runtime_attempts) == 0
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
            assert len(runtime_attempts) == 0
        finally:
            if schema_created:
                async with engine.begin() as connection:
                    await connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
            await engine.dispose()

    asyncio.run(verify())


def test_customer_collection_postgresql(caplog) -> None:
    settings = Settings()
    assert settings.app_env == "production"

    async def verify() -> None:
        schema = f"customer_collection_{uuid4().hex}"
        print(f"Isolated PostgreSQL schema: {schema}")
        engine = create_async_engine(
            settings.database_url.get_secret_value(),
            hide_parameters=True,
            pool_size=4,
            max_overflow=0,
            connect_args={
                "timeout": 15,
                "command_timeout": 60,
                "server_settings": {
                    "search_path": schema,
                    "application_name": "customer-collection-live",
                    "lock_timeout": "15000",
                    "statement_timeout": "60000",
                },
            },
        )
        factory = async_sessionmaker(engine, expire_on_commit=False)
        schema_created = False

        async def migrate(target: str, *, downgrade: bool = False) -> None:
            async with engine.begin() as connection:

                def apply(sync_connection) -> None:
                    config = Config()
                    config.set_main_option("script_location", str(ROOT / "migrations"))
                    config.attributes["connection"] = sync_connection
                    (command.downgrade if downgrade else command.upgrade)(config, target)

                await connection.run_sync(apply)

        try:
            async with engine.begin() as connection:
                await connection.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
            schema_created = True
            await migrate("head")
            secret_a, secret_b = uuid4().hex, uuid4().hex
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
                project_a, project_b = [p.id for p in projects]
                account_a, account_b = [a.id for a in accounts]
                owner, operator = User(), User()
                db.add_all([owner, operator])
                await db.flush()
                db.add_all(
                    UserIdentity(
                        user_id=user.id, identity_provider="bitrix", external_user_id=user.id
                    )
                    for user in (owner, operator)
                )
                db.add_all(
                    [
                        AccountMembership(account_id=a.id, user_id=owner.id, role="owner")
                        for a in accounts
                    ]
                )
                db.add(
                    AccountMembership(
                        account_id=account_a,
                        user_id=operator.id,
                        role="operator",
                    )
                )
                for project, secret in zip(projects, (secret_a, secret_b), strict=True):
                    db.add(
                        Channel(
                            project_id=project.id,
                            channel_id="site",
                            provider="website",
                            webhook_secret_hash=hash_webhook_secret(secret),
                        )
                    )
                    agent = Agent(project_id=project.id, status="active")
                    db.add(agent)
                    await db.flush()
                    release = AgentRelease(
                        project_id=project.id,
                        agent_id=agent.id,
                        version=1,
                        snapshot={
                            "scenario_graph": {
                                "schema_version": 1,
                                "groups": [],
                                "scenarios": [],
                            }
                        },
                    )
                    db.add(release)
                    await db.flush()
                    agent.active_release_id = release.id
                db.add(
                    Channel(
                        project_id=project_a,
                        channel_id="max",
                        provider="max",
                        webhook_secret_hash=hash_webhook_secret(secret_a),
                    )
                )

            principal = Principal(
                user_id=owner.id,
                account_id=account_a,
                role=AccountRole.OWNER,
                scopes=frozenset({"projects:read", "projects:write"}),
            )
            owner_token = create_access_token(
                subject=owner.id,
                account_id=account_a,
                scopes=principal.scopes,
            )

            async def database_session():
                async with factory() as db:
                    yield db

            # Only the session factory changes to this owned server schema.
            # Both owner and buyer JWTs, memberships and channel auth are real.
            app = FastAPI()
            app.include_router(router)
            register_exception_handlers(app)
            app.dependency_overrides[get_session] = database_session

            async def count_customers(project_id=project_a):
                async with factory() as db, db.begin():
                    return await db.scalar(
                        select(func.count())
                        .select_from(Customer)
                        .where(Customer.project_id == project_id)
                    )

            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://test",
                headers={"Authorization": f"Bearer {owner_token}"},
            ) as client:
                settings_path = f"/api/v1/projects/{project_a}/customer-collection-settings"
                context_path = f"/api/v1/projects/{project_a}/channels/site/customer-contexts"
                own_path = "/api/v1/chat/customer-collection"

                async def issue(
                    *,
                    sender="visitor",
                    chat="chat",
                    key=None,
                    path=context_path,
                    secret=secret_a,
                    extra=None,
                ):
                    return await client.post(
                        path,
                        headers={
                            "X-Chat-Channel-Secret": secret,
                            "Idempotency-Key": key or str(uuid4()),
                        },
                        json={
                            "external_user_id": sender,
                            "external_chat_id": chat,
                            **(extra or {}),
                        },
                    )

                async def read(token):
                    return await client.get(own_path, headers={"Authorization": f"Bearer {token}"})

                response = await client.get(own_path)
                assert response.status_code == 401
                assert response.headers["Cache-Control"] == "no-store"
                assert await count_customers() == 0
                response = await client.get(settings_path)
                assert response.status_code == 200 and not response.json()["configured"]
                assert response.headers["ETag"] == '"1"'
                response = await issue()
                assert response.status_code == 409
                assert response.json()["error"]["code"] == "customer_collection_not_configured"
                assert await count_customers() == 0

                consent = {
                    "consent": {"version": "v1", "text": "Согласие владельца проекта.\nТекст."}
                }
                headers = {"If-Match": '"1"', "Idempotency-Key": "configure"}
                for invalid in (
                    {"fields": [{"name": "phone", "required": False}]},
                    {"phone_default_region": "ZZ"},
                    {"consent": {"version": "v1", "text": "x" * 20001}},
                    {"consent": None},
                ):
                    response = await client.patch(settings_path, headers=headers, json=invalid)
                    assert response.status_code == 422
                    assert response.headers["Cache-Control"] == "no-store"
                    assert "x" * 100 not in response.text
                response = await client.patch(settings_path, headers=headers, json=consent)
                assert response.status_code == 200 and response.json()["revision"] == 2
                first_settings = response.json()
                response = await client.patch(
                    settings_path,
                    headers={
                        "If-Match": '"2"',
                        "Idempotency-Key": "region",
                    },
                    json={"phone_default_region": "RU"},
                )
                assert response.status_code == 200 and response.json()["revision"] == 3
                # The original body replays before revision comparison, even if a
                # caller sends a different syntactically valid old/current ETag.
                response = await client.patch(
                    settings_path,
                    headers={
                        **headers,
                        "If-Match": '"3"',
                    },
                    json=consent,
                )
                assert response.status_code == 200 and response.json() == first_settings
                response = await client.patch(
                    settings_path, headers=headers, json={"phone_default_region": "US"}
                )
                assert response.status_code == 409
                response = await client.patch(
                    settings_path,
                    headers={
                        "Idempotency-Key": "configure",
                    },
                    json=consent,
                )
                assert response.status_code == 428
                response = await client.patch(
                    settings_path,
                    headers={
                        "If-Match": '"1"',
                        "Idempotency-Key": "stale",
                    },
                    json=consent,
                )
                assert response.status_code == 409
                response = await client.patch(
                    settings_path,
                    headers={
                        "If-Match": '"3"',
                        "Idempotency-Key": "rewrite-consent",
                    },
                    json={"consent": {"version": "v1", "text": "Другой текст"}},
                )
                assert response.status_code == 409
                assert response.json()["error"]["code"] == "customer_consent_version_conflict"

                foreign_owner_token = create_access_token(
                    subject=owner.id,
                    account_id=account_b,
                    scopes=principal.scopes,
                )
                client.headers["Authorization"] = f"Bearer {foreign_owner_token}"
                assert (await client.get(settings_path)).status_code == 404
                operator_token = create_access_token(
                    subject=operator.id,
                    account_id=account_a,
                    scopes=principal.scopes,
                )
                client.headers["Authorization"] = f"Bearer {operator_token}"
                assert (await client.get(settings_path)).status_code == 403
                client.headers["Authorization"] = f"Bearer {owner_token}"

                assert (await issue(secret=secret_b)).status_code == 401
                assert (
                    await issue(path=context_path.replace("/site/", "/max/"))
                ).status_code == 401
                assert (
                    await issue(path=context_path.replace(project_a, project_b))
                ).status_code == 401
                assert (await issue(extra={"customer_id": new_id()})).status_code == 422
                assert (await issue(sender="x" * 256)).status_code == 422
                assert await count_customers() == 0
                owner_token = create_access_token(
                    subject=principal.user_id,
                    account_id=account_a,
                    scopes=principal.scopes,
                )
                assert (await read(owner_token)).status_code == 401
                assert (
                    await client.post(
                        context_path,
                        headers={
                            "Authorization": f"Bearer {owner_token}",
                            "Idempotency-Key": "owner",
                        },
                        json={"external_user_id": "visitor", "external_chat_id": "chat"},
                    )
                ).status_code == 401

                response = await issue(key="first-context")
                assert response.status_code == 201, response.text
                original = response.json()
                token = original["context_token"]
                context = verify_buyer_token(token)
                assert original == (await issue(key="first-context")).json()
                assert await count_customers() == 1
                assert (await issue(key="first-context", sender="other")).status_code == 409
                assert (await issue(sender="other")).status_code == 409
                assert await count_customers() == 1
                with pytest.raises(InvalidAccessToken):
                    verify_access_token(token)
                response = await read(token)
                assert response.status_code == 200 and response.json()["next_field"] == "name"
                description = response.json()
                assert response.headers["ETag"] == '"1"'
                assert [f["name"] for f in description["schema"]["fields"]] == [
                    "name",
                    "phone",
                    "email",
                ]
                assert description["schema"]["fields"][2]["skip_action"] == "skip"
                assert "unrelated" not in response.text and "customer_id" not in response.text

                for change in (
                    {"account_id": account_b},
                    {"project_id": project_b},
                    {"customer_id": new_id()},
                    {"collection_id": new_id()},
                    {"identity_id": new_id()},
                    {"session_id": new_id()},
                    {"external_user_id": "other"},
                    {"external_chat_id": "other"},
                    {"channel_id": "max"},
                    {"dialog_generation": 1},
                    {"schema_revision": 100},
                    {"jti": new_id()},
                ):
                    forged = create_buyer_token(
                        context.model_copy(update=change),
                        expires_at=datetime.now(UTC) + timedelta(minutes=30),
                    )
                    assert (await read(forged)).status_code == 401
                expired = create_buyer_token(
                    context, expires_at=datetime.now(UTC) - timedelta(seconds=1)
                )
                assert (await read(expired)).status_code == 401
                parts = token.split(".")
                parts[2] = ("A" if parts[2][0] != "A" else "B") + parts[2][1:]
                assert (await read(".".join(parts))).status_code == 401

                # The persisted draft belongs to the collection, never variables or
                # the completed profile. Restart/credential refresh does not erase it.
                async with factory() as db, db.begin():
                    draft = await db.get(CustomerContactCollection, context.collection_id)
                    draft.accepted_values = {"name": "Тестовое имя"}
                    draft.next_field = "phone"
                    draft.status = "collecting"
                    draft.revision += 1
                refreshed = (await issue(key="refresh")).json()
                token = refreshed["context_token"]
                assert refreshed["collection_id"] == context.collection_id
                assert (await read(original["context_token"])).status_code == 401
                response = await read(token)
                assert response.json()["next_field"] == "phone"
                assert "Тестовое имя" not in response.text
                async with factory() as db, db.begin():
                    draft = await db.get(CustomerContactCollection, context.collection_id)
                    dialog = await db.get(DialogSession, context.session_id)
                    customer = await db.get(Customer, context.customer_id)
                    identity = await db.get(CustomerIdentity, context.identity_id)
                    assert draft.accepted_values == {"name": "Тестовое имя"}
                    assert dialog.variables == {} and customer.profile == {}
                    assert customer.consent_status == "pending"
                    assert identity.verification_status == "unverified"
                    assert (await db.get(Project, project_a)).settings["unrelated"] == {
                        "preserved": True
                    }

                # Closing or requesting a refresh does not itself reopen a dialog.
                async with factory() as db, db.begin():
                    opened = await open_or_resume_session(
                        db,
                        project_id=project_a,
                        channel_id="site",
                        customer_id=f"website:{context.identity_id}",
                        external_chat_id="chat",
                        worker_id="collection-test",
                        lease_seconds=60,
                    )
                    await close_session(db, lease=opened.lease, reason="manual", closed_by="test")
                response = await issue(key="closed-refresh")
                token = response.json()["context_token"]
                async with factory() as db, db.begin():
                    dialog = await db.get(DialogSession, context.session_id)
                    assert dialog.state == "closed" and dialog.reopen_count == 0
                    opened = await open_or_resume_session(
                        db,
                        project_id=project_a,
                        channel_id="site",
                        customer_id=f"website:{context.identity_id}",
                        external_chat_id="chat",
                        worker_id="collection-test",
                        lease_seconds=60,
                    )
                    await release_session_lease(db, lease=opened.lease)
                assert (await read(token)).status_code == 401
                token = (await issue(key="reopened-refresh")).json()["context_token"]
                assert (await read(token)).json()["next_field"] == "phone"
                async with factory() as db, db.begin():
                    draft = await db.get(CustomerContactCollection, context.collection_id)
                    draft.context_expires_at = datetime.now(UTC) - timedelta(seconds=1)
                assert (await read(token)).status_code == 401
                token = (await issue()).json()["context_token"]

                # Revision change invalidates pending capability; a newly
                # authenticated context keeps the accepted draft and current step.
                response = await client.patch(
                    settings_path,
                    headers={
                        "If-Match": '"3"',
                        "Idempotency-Key": "new-form-revision",
                    },
                    json={"phone_default_region": "US"},
                )
                assert response.status_code == 200
                assert (await read(token)).status_code == 409
                token = (await issue()).json()["context_token"]
                assert (await read(token)).json()["next_field"] == "phone"

                concurrent = await asyncio.gather(issue(), issue())
                assert all(r.status_code == 201 for r in concurrent)
                assert {r.json()["collection_id"] for r in concurrent} == {context.collection_id}
                assert await count_customers() == 1

                async with factory() as db, db.begin():
                    db.add(
                        Channel(
                            project_id=project_a,
                            channel_id="second-site",
                            provider="website",
                            webhook_secret_hash=hash_webhook_secret(secret_b),
                        )
                    )
                second_site = await issue(
                    path=context_path.replace("/site/", "/second-site/"),
                    secret=secret_b,
                )
                assert second_site.status_code == 201
                second_context = verify_buyer_token(second_site.json()["context_token"])
                assert second_context.customer_id != context.customer_id
                assert await count_customers() == 2

                # Different connection namespaces never merge visitors, even in
                # one project. Another account/project has its own independent card.
                async with factory() as db, db.begin():
                    project = await db.get(Project, project_b)
                    await update_collection_settings(
                        db,
                        project=project,
                        actor_id=principal.user_id,
                        expected_revision=1,
                        patch=CollectionSettingsPatch.model_validate(consent),
                    )
                foreign = await issue(
                    path=context_path.replace(project_a, project_b), secret=secret_b
                )
                assert foreign.status_code == 201
                foreign_context = verify_buyer_token(foreign.json()["context_token"])
                assert foreign_context.customer_id != context.customer_id
                assert await count_customers(project_b) == 1
                with pytest.raises(IntegrityError):
                    async with factory() as db, db.begin():
                        draft = await db.get(CustomerContactCollection, context.collection_id)
                        draft.customer_id = foreign_context.customer_id
                        await db.flush()
                with pytest.raises(DBAPIError):
                    async with factory() as db, db.begin():
                        await db.execute(
                            text(
                                "UPDATE customer_consent_versions SET text = 'changed' "
                                "WHERE project_id = :project_id"
                            ),
                            {"project_id": project_a},
                        )

                async with factory() as db, db.begin():
                    db.add_all(Customer(project_id=project_a, profile={}) for _ in range(48))
                assert (await issue()).status_code == 201
                assert (await issue(sender="new", chat="new")).status_code == 409
                assert await count_customers() == 50
                # GETs and context issuance neither construct a runtime nor append
                # messages/jobs/LLM calls. No provider or billing admission is used.
                async with factory() as db, db.begin():
                    for table in ("llm_calls", "chat_messages", "background_jobs"):
                        assert await db.scalar(text(f'SELECT count(*) FROM "{table}"')) == 0

                # Step 4 uses the same production HTTP services and owned DB schema.
                form_token = foreign.json()["context_token"]
                form_context = verify_buyer_token(form_token)
                valid_form = {
                    "name": "  Контакт Ω  ",
                    "phone": "+7 (999) 123-45-67",
                    "email": "Person@EXAMPLE.COM",
                    "consent": {"version": "v1", "accepted": True},
                }

                async def post_form(
                    body, *, token=form_token, revision=None, key=None, omit_header=None
                ):
                    if revision is None:
                        revision = (await read(token)).json()["revision"]
                    headers = {
                        "Authorization": f"Bearer {token}",
                        "If-Match": f'"{revision}"',
                        "Idempotency-Key": key or str(uuid4()),
                    }
                    if omit_header:
                        headers.pop(omit_header)
                    return await client.post(own_path, headers=headers, json=body)

                # Different commands compete for the same initial revision;
                # exactly one may change the card, independent of idempotency keys.
                competing_context = await issue(
                    sender="competing",
                    chat="competing",
                    path=context_path.replace(project_a, project_b),
                    secret=secret_b,
                )
                competing_token = competing_context.json()["context_token"]
                competing_forms = [
                    {**valid_form, "name": "Concurrent A"},
                    {**valid_form, "name": "Concurrent B"},
                ]
                competing_results = await asyncio.gather(
                    *[
                        post_form(
                            body,
                            token=competing_token,
                            revision=1,
                            key=f"different-command-{index}",
                        )
                        for index, body in enumerate(competing_forms)
                    ]
                )
                assert sorted(r.status_code for r in competing_results) == [200, 409]
                winner = next(i for i, r in enumerate(competing_results) if r.status_code == 200)
                loser = competing_results[1 - winner]
                assert loser.json()["error"]["code"] == "customer_collection_revision_conflict"
                async with factory() as db, db.begin():
                    competing = verify_buyer_token(competing_token)
                    saved_customer = await db.get(Customer, competing.customer_id)
                    assert saved_customer.profile["name"] == competing_forms[winner]["name"]
                    assert saved_customer.revision == 2
                    assert saved_customer.active_collection_id == competing.collection_id
                    assert (
                        await db.scalar(
                            select(func.count())
                            .select_from(AuditLog)
                            .where(
                                AuditLog.action == "customer.collection.completed",
                                AuditLog.entity_id == competing.customer_id,
                            )
                        )
                        == 1
                    )

                initial_revision = (await read(form_token)).json()["revision"]
                invalid_fields = [
                    ("name", ""),
                    ("name", "   "),
                    ("name", "имя\n"),
                    ("name", "x" * 161),
                    ("name", "имя\u202e"),
                    ("phone", ""),
                    ("phone", "7999letters"),
                    ("phone", "+7123"),
                    ("phone", "+999123456789"),
                    ("phone", "+" + "7" * 16),
                    ("phone", "9991234567"),
                    ("phone", "+7\t9991234567"),
                    ("email", "without-at"),
                    ("email", "@example.com"),
                    ("email", "local@"),
                    ("email", "local@localhost"),
                    ("email", "local@example..com"),
                ]
                for field, value in invalid_fields:
                    invalid = {**valid_form, field: value}
                    result = await post_form(invalid, revision=initial_revision)
                    assert result.status_code == 422, (field, result.text)
                    assert result.json()["error"]["details"][0]["field"].endswith(field)
                    assert valid_form["phone"] not in result.text
                    assert valid_form["email"] not in result.text
                for extra in (
                    {"completion": True},
                    {"verification_status": "verified"},
                    {"customer_id": context.customer_id},
                    {"project_id": project_a},
                ):
                    assert (await post_form({**valid_form, **extra})).status_code == 422
                assert (
                    await post_form(
                        {**valid_form, "consent": {"version": "v1", "accepted": "true"}}
                    )
                ).status_code == 422
                missing_consent = {k: v for k, v in valid_form.items() if k != "consent"}
                assert (await post_form(missing_consent)).status_code == 422
                assert (
                    await post_form(
                        {**valid_form, "consent": {"version": "wrong", "accepted": True}}
                    )
                ).status_code == 409
                assert (
                    await post_form(valid_form, token=owner_token, revision=1)
                ).status_code == 401

                # Empty/omitted-by-value email is valid on the website, but refusal
                # keeps only a draft. No contact readiness or verification is invented.
                for email in (None, "", "  ", "Person@EXAMPLE.COM"):
                    declined = {
                        **valid_form,
                        "email": email,
                        "consent": {"version": "v1", "accepted": False},
                    }
                    result = await post_form(declined)
                    assert result.status_code == 200 and result.json()["next_field"] == "consent"
                    assert result.json()["status"] == "collecting"
                async with factory() as db, db.begin():
                    customer = await db.get(Customer, form_context.customer_id)
                    draft = await db.get(CustomerContactCollection, form_context.collection_id)
                    assert customer.profile == {} and customer.active_collection_id is None
                    assert draft.consent_accepted_at is None and draft.consent_action_ref is None
                    assert draft.accepted_values["email"] == "Person@example.com"
                    assert not await customer_collection_ready(
                        db,
                        project_id=project_b,
                        customer_id=customer.id,
                        identity_id=form_context.identity_id,
                    )
                    customer.profile = {"phone": "+12025550123", "legacy": "preserved"}
                    identity = await db.get(CustomerIdentity, form_context.identity_id)
                    identity.verification_status = "verified"
                    identity.contact_value = "+12025550123"
                    identity.verified_at = datetime.now(UTC)
                    identity.verification_source = "previous-proof"
                current_revision = (await read(form_token)).json()["revision"]
                with pytest.raises(RuntimeError, match="rollback-form"):
                    async with factory() as db, db.begin():
                        await submit_customer_collection(
                            db,
                            context=form_context,
                            expected_revision=current_revision,
                            idempotency_key="rolled-back",
                            values={k: valid_form[k] for k in ("name", "phone", "email")},
                            consent_version="v1",
                            accepted=True,
                        )
                        raise RuntimeError("rollback-form")
                async with factory() as db, db.begin():
                    customer = await db.get(Customer, form_context.customer_id)
                    draft = await db.get(CustomerContactCollection, form_context.collection_id)
                    assert customer.active_collection_id is None and customer.revision == 1
                    assert customer.profile == {"phone": "+12025550123", "legacy": "preserved"}
                    assert draft.status == "collecting" and draft.consent_accepted_at is None

                async with factory() as db, db.begin():
                    opened = await open_or_resume_session(
                        db,
                        project_id=project_b,
                        channel_id="site",
                        customer_id=f"website:{form_context.identity_id}",
                        external_chat_id="chat",
                        worker_id="late-form",
                        lease_seconds=60,
                    )
                    await close_session(db, lease=opened.lease, reason="manual", closed_by="test")
                submissions = await asyncio.gather(
                    *[
                        post_form(valid_form, revision=current_revision, key="complete-once")
                        for _ in range(2)
                    ]
                )
                assert all(r.status_code == 200 for r in submissions), [r.text for r in submissions]
                receipt = submissions[0].json()
                async with factory() as db, db.begin():
                    assert (await db.get(DialogSession, form_context.session_id)).state == "closed"
                assert receipt == submissions[1].json()
                assert receipt["status"] == "completed" and receipt["next_field"] is None
                assert (
                    await post_form(valid_form, revision=current_revision, key="complete-once")
                ).json() == receipt
                assert (
                    await post_form(
                        {**valid_form, "name": "other"},
                        revision=current_revision,
                        key="complete-once",
                    )
                ).status_code == 409
                assert (
                    await post_form(valid_form, key="complete-once", omit_header="If-Match")
                ).status_code == 428
                assert (
                    await post_form(valid_form, key="complete-once", omit_header="Idempotency-Key")
                ).status_code == 428
                assert (
                    await post_form(valid_form, revision=current_revision, key="stale-form")
                ).json()["error"]["code"] == "customer_collection_revision_conflict"
                assert (await post_form(valid_form)).json() == receipt
                assert (await post_form({**valid_form, "name": "other"})).status_code == 409
                for private_value in ("Контакт Ω", "+79991234567", "Person@example.com"):
                    assert private_value not in submissions[0].text
                    assert private_value not in caplog.text
                async with factory() as db, db.begin():
                    customer = await db.get(Customer, form_context.customer_id)
                    record = await db.get(CustomerContactCollection, form_context.collection_id)
                    identity = await db.get(CustomerIdentity, form_context.identity_id)
                    assert customer.profile == {
                        "name": "Контакт Ω",
                        "phone": "+79991234567",
                        "email": "Person@example.com",
                        "legacy": "preserved",
                    }
                    assert customer.active_collection_id == record.id and customer.revision == 2
                    assert (
                        customer.consent_status == "accepted" and customer.consent_version == "v1"
                    )
                    assert record.accepted_values == {} and record.consent_action_ref.startswith(
                        "website:"
                    )
                    assert (
                        record.completed_at is not None and record.consent_accepted_at is not None
                    )
                    assert (
                        identity.verification_status == "unverified"
                        and identity.verified_at is None
                    )
                    assert identity.contact_value is None and identity.verification_source is None
                    assert await customer_collection_ready(
                        db, project_id=project_b, customer_id=customer.id, identity_id=identity.id
                    )
                    assert not await customer_collection_ready(
                        db,
                        project_id=project_b,
                        customer_id=customer.id,
                        identity_id=context.identity_id,
                    )
                    assert (
                        await db.scalar(
                            select(func.count())
                            .select_from(AuditLog)
                            .where(
                                AuditLog.action == "customer.collection.completed",
                                AuditLog.entity_id == customer.id,
                            )
                        )
                        == 1
                    )
                with pytest.raises(DBAPIError):
                    async with factory() as db, db.begin():
                        record = await db.get(CustomerContactCollection, form_context.collection_id)
                        record.consent_action_ref = "forged"
                        await db.flush()
                # A rollback cannot silently erase accepted consent evidence.
                with pytest.raises(DBAPIError):
                    await migrate("20270116_customer_collection", downgrade=True)

                # Reopening/refresh retains card readiness and the accepted edition.
                async with factory() as db, db.begin():
                    opened = await open_or_resume_session(
                        db,
                        project_id=project_b,
                        channel_id="site",
                        customer_id=f"website:{form_context.identity_id}",
                        external_chat_id="chat",
                        worker_id="completed-form",
                        lease_seconds=60,
                    )
                    await close_session(db, lease=opened.lease, reason="manual", closed_by="test")
                    opened = await open_or_resume_session(
                        db,
                        project_id=project_b,
                        channel_id="site",
                        customer_id=f"website:{form_context.identity_id}",
                        external_chat_id="chat",
                        worker_id="completed-form",
                        lease_seconds=60,
                    )
                    await release_session_lease(db, lease=opened.lease)
                    project = await db.get(Project, project_b)
                    await update_collection_settings(
                        db,
                        project=project,
                        actor_id=owner.id,
                        expected_revision=2,
                        patch=CollectionSettingsPatch.model_validate(
                            {
                                "phone_default_region": "RU",
                                "consent": {"version": "v2", "text": "Новая редакция согласия"},
                            }
                        ),
                    )
                refreshed = await issue(
                    path=context_path.replace(project_a, project_b), secret=secret_b
                )
                ready_form = await read(refreshed.json()["context_token"])
                assert ready_form.json()["status"] == "completed"
                assert ready_form.json()["schema"]["consent"]["version"] == "v1"
                national = await issue(
                    sender="national",
                    chat="national",
                    path=context_path.replace(project_a, project_b),
                    secret=secret_b,
                )
                national_token = national.json()["context_token"]
                national_form = {
                    **valid_form,
                    "phone": "8 (999) 123-45-67",
                    "email": "User@пример.рф",
                    "consent": {"version": "v2", "accepted": True},
                }
                assert (await post_form(national_form, token=national_token)).status_code == 200
                async with factory() as db, db.begin():
                    national_ctx = verify_buyer_token(national_token)
                    national_customer = await db.get(Customer, national_ctx.customer_id)
                    assert national_customer.profile["phone"] == "+79991234567"
                    assert national_customer.profile["email"] == "User@пример.рф"
                with pytest.raises(DBAPIError):
                    async with factory() as db, db.begin():
                        another = await db.get(Customer, national_ctx.customer_id)
                        another.active_collection_id = form_context.collection_id
                        await db.flush()

                # Trusted messenger answers are persisted events, bound to a durable
                # question/field/revision, not arbitrary text or browser flags.
                async with factory() as db, db.begin():
                    db.add(Channel(project_id=project_b, channel_id="max-form", provider="max"))
                    max_settings = deepcopy(DEFAULT_DIALOG_SETTINGS)
                    max_settings["schedule"]["enabled"] = False
                    max_settings["inbound_buffer"]["enabled"] = False
                    db.add(
                        ProjectDialogSettings(
                            project_id=project_b, revision=1, settings=max_settings
                        )
                    )
                async with factory() as db, db.begin():
                    chat_customer = await resolve_inbound_customer(
                        db,
                        project_id=project_b,
                        channel_id="max-form",
                        external_customer_id="max:710",
                        external_chat_id="max:dialog:710",
                    )
                    opened = await open_or_resume_session(
                        db,
                        project_id=project_b,
                        channel_id="max-form",
                        customer_id="max:710",
                        external_chat_id="max:dialog:710",
                        worker_id="contact-test",
                        lease_seconds=60,
                    )
                    dialog = await db.get(DialogSession, opened.session_id)
                    bind_session_customer(
                        dialog, customer=chat_customer, external_customer_id="max:710"
                    )
                    chat_session_id, chat_customer_id = dialog.id, chat_customer.id
                    await release_session_lease(db, lease=opened.lease)

                async def question():
                    async with factory() as db, db.begin():
                        q = await prepare_customer_collection_question(
                            db, project_id=project_b, session_id=chat_session_id
                        )
                        if q is None:
                            return None
                        assert (
                            await prepare_customer_collection_question(
                                db, project_id=project_b, session_id=chat_session_id
                            )
                        ).id == q.id
                        return q.id, dict(q.content)

                async def chat_event(value, *, callback=False, sender="max:710"):
                    provider_event_id = str(uuid4())
                    async with factory() as db, db.begin():
                        await ingest_channel_event(
                            db,
                            project_id=project_b,
                            channel_id="max-form",
                            provider_event_id=provider_event_id,
                            event_type="callback" if callback else "message",
                            normalized_event={
                                "customer_id": sender,
                                "external_chat_id": "max:dialog:710",
                                "external_message_id": provider_event_id,
                                "text": value,
                                "update_type": "message_callback"
                                if callback
                                else "message_created",
                            },
                            correlation_id=str(uuid4()),
                        )
                        return await db.scalar(
                            select(InboxEvent.id).where(
                                InboxEvent.provider_event_id == provider_event_id
                            )
                        )

                async def answer(q, value, *, callback=False, event_id=None, sender="max:710"):
                    event_id = event_id or await chat_event(value, callback=callback, sender=sender)
                    async with factory() as db, db.begin():
                        result = await accept_customer_collection_answer(
                            db, inbox_event_id=event_id, question_id=q[0]
                        )
                    return event_id, result

                q = await question()
                _, bad = await answer(q, "  ")
                assert bad["error"]["field"] == "name" and bad["next_field"] == "name"
                first_event, named = await answer(q, "Покупатель в чате")
                assert named["next_field"] == "phone"
                assert (await answer(q, "ignored", event_id=first_event))[1] == named
                async with factory() as db, db.begin():
                    record = await db.get(CustomerContactCollection, named["collection_id"])
                    old_draft_revision = record.revision
                    old_schema_revision = record.schema_revision
                    project = await db.get(Project, project_b)
                    await update_collection_settings(
                        db,
                        project=project,
                        actor_id=owner.id,
                        expected_revision=3,
                        patch=CollectionSettingsPatch.model_validate(
                            {
                                "consent": {"version": "v3", "text": "Следующая редакция согласия"},
                            }
                        ),
                    )
                assert (await answer(q, "ignored", event_id=first_event))[1] == named
                async with factory() as db, db.begin():
                    record = await db.get(CustomerContactCollection, named["collection_id"])
                    assert record.revision == old_draft_revision
                    assert record.schema_revision == old_schema_revision
                with pytest.raises(CustomerCollectionError):
                    await answer(q, "Другая доставка старого ответа")
                q_phone = await question()
                with pytest.raises(CustomerCollectionError):
                    await answer(q_phone, "+79991234567", sender="max:711")
                _, bad = await answer(q_phone, "call-me")
                assert bad["error"]["field"] == "phone"
                # A pause/reopen changes generation, retaining the already accepted name.
                async with factory() as db, db.begin():
                    opened = await open_or_resume_session(
                        db,
                        project_id=project_b,
                        channel_id="max-form",
                        customer_id="max:710",
                        external_chat_id="max:dialog:710",
                        worker_id="contact-test",
                        lease_seconds=60,
                    )
                    await close_session(db, lease=opened.lease, reason="manual", closed_by="test")
                    opened = await open_or_resume_session(
                        db,
                        project_id=project_b,
                        channel_id="max-form",
                        customer_id="max:710",
                        external_chat_id="max:dialog:710",
                        worker_id="contact-test",
                        lease_seconds=60,
                    )
                    await release_session_lease(db, lease=opened.lease)
                with pytest.raises(CustomerCollectionError):
                    await answer(q_phone, "+79991234567")
                q_phone = await question()
                _, phoned = await answer(q_phone, "8 (999) 123-45-67")
                assert phoned["next_field"] == "email"
                q_email = await question()
                for value in ("", "skip", "почта-без-домена"):
                    assert (await answer(q_email, value))[1]["error"]["field"] == "email"
                assert (await answer(q_email, "skip", callback=True))[1]["error"][
                    "field"
                ] == "email"
                _, skipped = await answer(q_email, q_email[1]["actions"]["skip"], callback=True)
                assert skipped["next_field"] == "consent"
                q_consent = await question()
                assert (await answer(q_consent, "да"))[1]["error"]["field"] == "consent"
                assert (await answer(q_consent, "accept", callback=True))[1]["error"][
                    "field"
                ] == "consent"
                _, declined = await answer(
                    q_consent, q_consent[1]["actions"]["decline"], callback=True
                )
                assert declined["next_field"] == "consent" and declined["status"] == "collecting"
                async with factory() as db, db.begin():
                    record = await db.get(CustomerContactCollection, declined["collection_id"])
                    assert record.accepted_values == {
                        "name": "Покупатель в чате",
                        "phone": "+79991234567",
                        "email": None,
                    }
                    assert (await db.get(Customer, chat_customer_id)).profile == {}
                accepted_event = await chat_event(q_consent[1]["actions"]["accept"], callback=True)
                complete_answers = await asyncio.gather(
                    *[answer(q_consent, "ignored", event_id=accepted_event) for _ in range(2)]
                )
                assert complete_answers[0][1] == complete_answers[1][1]
                assert complete_answers[0][1]["status"] == "completed"
                assert await question() is None
                async with factory() as db, db.begin():
                    opened = await open_or_resume_session(
                        db,
                        project_id=project_b,
                        channel_id="max-form",
                        customer_id="max:710",
                        external_chat_id="max:group:710",
                        worker_id="contact-test",
                        lease_seconds=60,
                    )
                    group_dialog = await db.get(DialogSession, opened.session_id)
                    own_customer = await db.get(Customer, chat_customer_id)
                    bind_session_customer(
                        group_dialog, customer=own_customer, external_customer_id="max:710"
                    )
                    group_session_id = group_dialog.id
                    await release_session_lease(db, lease=opened.lease)
                with pytest.raises(CustomerCollectionError) as private_chat:
                    async with factory() as db, db.begin():
                        await prepare_customer_collection_question(
                            db,
                            project_id=project_b,
                            session_id=group_session_id,
                        )
                assert private_chat.value.code == "customer_collection_private_chat_required"
                async with factory() as db, db.begin():
                    customer = await db.get(Customer, chat_customer_id)
                    record = await db.get(CustomerContactCollection, customer.active_collection_id)
                    assert customer.profile == {
                        "name": "Покупатель в чате",
                        "phone": "+79991234567",
                        "email": None,
                    }
                    assert (
                        record.accepted_values == {}
                        and record.consent_action_ref == f"inbox:{accepted_event}"
                    )
                    assert (await db.get(DialogSession, chat_session_id)).variables == {}
                    assert await db.scalar(text("SELECT count(*) FROM llm_calls")) == 0
                assert (
                    "Покупатель в чате" not in caplog.text
                    and "Person@example.com" not in caplog.text
                )

            # Exercise the production erasure order only on our owned project.
            # Retention/scheduling are outside this FK-order check.
            async with factory() as db, db.begin():
                project = await db.get(Project, project_b)
                project.status = "archived"
                await db.flush()
                await _delete_project_rows(db, project_b)
            async with factory() as db, db.begin():
                assert await db.get(Project, project_b) is None
                for table in ("customer_contact_collections", "customer_consent_versions"):
                    assert (
                        await db.scalar(
                            text(f'SELECT count(*) FROM "{table}" WHERE project_id = :project_id'),
                            {"project_id": project_b},
                        )
                        == 0
                    )

            # Additive upgrade/downgrade touches only this owned schema. Historical
            # cards remain empty/unverified; no consent/completion is manufactured.
            await migrate("20270115_customer_identity", downgrade=True)
            await migrate("head")
            await engine.dispose()
            assert await count_customers() == 50
            async with factory() as db, db.begin():
                customer = await db.get(Customer, context.customer_id)
                assert customer.profile == {} and customer.consent_version is None
                assert (
                    await db.scalar(select(func.count()).select_from(CustomerContactCollection))
                    == 0
                )
        finally:
            if schema_created:
                async with engine.begin() as connection:
                    await connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
            await engine.dispose()

    asyncio.run(verify())


@pytest.mark.parametrize(
    "value,expected",
    [
        ("a" * 32, "skip"),
        ("b" * 32, "accept"),
        ("c" * 32, "decline"),
        ("skip", None),
        ("accept", None),
        ("да", None),
        ("Пропустить", None),
        ("\ud800", None),
        (None, None),
        ({"accepted": True}, None),
    ],
)
def test_customer_collection_callback_actions(value, expected):
    actions = {"skip": "a" * 32, "accept": "b" * 32, "decline": "c" * 32}
    assert _collection_callback_action(value, actions) == expected


def test_customer_gate_postgresql(monkeypatch) -> None:
    """Production Inbox/runtime, actual durable rows and an external provider boundary."""
    settings = Settings()
    assert settings.app_env == "production"

    async def verify() -> None:
        schema = f"customer_gate_{uuid4().hex}"
        print(f"Isolated PostgreSQL schema: {schema}")
        engine = create_async_engine(
            settings.database_url.get_secret_value(),
            hide_parameters=True,
            pool_size=6,
            max_overflow=0,
            connect_args={
                "timeout": 15,
                "command_timeout": 60,
                "server_settings": {
                    "search_path": schema,
                    "application_name": "customer-gate-live",
                    "lock_timeout": "15000",
                    "statement_timeout": "60000",
                },
            },
        )
        factory = async_sessionmaker(engine, expire_on_commit=False)
        created = False
        snapshot = {
            "response_settings": {"unmatched_action": "handoff_to_operator"},
            "scenario_graph": {
                "schema_version": 2,
                "groups": [{"id": "default", "name": "Default"}],
                "scenarios": [
                    {
                        "id": "buyer",
                        "group_id": "default",
                        "enabled": True,
                        "priority": 10,
                        "entry_node_id": "start",
                        "nodes": [
                            {"id": "start", "type": "trigger", "event": "message.received"},
                            {
                                "id": "answer",
                                "type": "llm",
                                "goal": "Answer the product question",
                                "completion_condition": "Always continue the conversation",
                                "outcomes": [{"id": "done", "description": "Done"}],
                                "extraction_schema": [],
                            },
                            {"id": "end", "type": "end"},
                        ],
                        "edges": [
                            {"source": "start", "target": "answer"},
                            {"source": "answer", "target": "end", "branch": "done"},
                        ],
                    }
                ],
            },
        }

        class Provider:
            def __init__(self):
                self.requests = []
                self.counts = 0
                self.pause_next = False
                self.started = asyncio.Event()
                self.finish = asyncio.Event()

            async def count_request(self, **kwargs):
                self.counts += 1
                return 1

            async def generate(self, *, messages, tools):
                self.requests.append(deepcopy(messages))
                if self.pause_next:
                    self.pause_next = False
                    self.started.set()
                    await self.finish.wait()
                return ModelTurn(
                    text=json.dumps(
                        {
                            "stage_complete": False,
                            "outcome": None,
                            "response_text": "Помогу выбрать товар.",
                            "extracted_values": {},
                        }
                    ),
                    input_tokens=2,
                    output_tokens=1,
                )

        provider = Provider()
        factories = []
        embeddings = []

        def executor_factory(release_snapshot):
            factories.append(release_snapshot)
            return ProviderLLMNodeExecutor(provider, legacy_unpinned_prices=True)

        def embedding_factory(model_id):
            embeddings.append(model_id)
            raise AssertionError("No semantic embeddings are expected in this graph")

        def handlers(client, worker_id="customer-gate-live"):
            return build_production_handlers(
                worker_id=worker_id,
                lease_seconds=60,
                max_api_client=client,
                session_factory=factory,
                llm_node_executor_factory=executor_factory,
                embedding_provider_factory=embedding_factory,
            )

        async def accept(sender, value, *, callback=False, channel="max", chat=None):
            provider_id = uuid4().hex
            async with factory() as db, db.begin():
                result = await ingest_channel_event(
                    db,
                    project_id=project_id,
                    channel_id=channel,
                    provider_event_id=provider_id,
                    event_type="callback" if callback else "message",
                    normalized_event={
                        "customer_id": f"max:{sender}" if channel == "max" else sender,
                        "external_chat_id": chat or f"max:dialog:{sender}",
                        "external_message_id": provider_id,
                        "text": value,
                        "update_type": "message_callback" if callback else "message_created",
                        "customer_pending": {"root_id": "forged"},
                        "customer_cursor": {"version": 999},
                    },
                    correlation_id=uuid4().hex,
                )
                return result.event_id

        async def event_state(event_id):
            async with factory() as db, db.begin():
                return await db.get(InboxEvent, event_id)

        async def current_question(session_id):
            async with factory() as db, db.begin():
                return await db.scalar(
                    select(ChatMessage)
                    .where(
                        ChatMessage.session_id == session_id,
                        ChatMessage.content["source"].as_string() == "customer_collection",
                    )
                    .order_by(ChatMessage.created_at.desc(), ChatMessage.id.desc())
                    .limit(1)
                )

        async def close(session_id):
            async with factory() as db, db.begin():
                dialog = await db.get(DialogSession, session_id)
                opened = await open_or_resume_session(
                    db,
                    project_id=project_id,
                    channel_id=dialog.channel_id,
                    customer_id=dialog.customer_id,
                    external_chat_id=dialog.external_chat_id,
                    worker_id="customer-gate-close",
                    lease_seconds=60,
                )
                await close_session(db, lease=opened.lease, reason="manual", closed_by="system")

        try:
            async with engine.begin() as connection:
                await connection.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
            created = True
            async with engine.begin() as connection:

                def migrate(sync_connection):
                    config = Config()
                    config.set_main_option("script_location", str(ROOT / "migrations"))
                    config.attributes["connection"] = sync_connection
                    command.upgrade(config, "head")

                await connection.run_sync(migrate)
            async with factory() as db, db.begin():
                account, owner = Account(status="active"), User()
                db.add_all([account, owner])
                await db.flush()
                project = Project(
                    id=new_id(),
                    account_id=account.id,
                    locale="ru",
                    timezone="Europe/Samara",
                    settings={"currency": "RUB"},
                    status="active",
                )
                db.add(project)
                await db.flush()
                project_id = project.id
                db.add_all(
                    [
                        Channel(project_id=project_id, channel_id="max", provider="max"),
                        Channel(project_id=project_id, channel_id="site", provider="website"),
                        Channel(project_id=project_id, channel_id="plain:demo", provider="plain"),
                        Channel(
                            project_id=project_id, channel_id="buttons:demo", provider="buttons"
                        ),
                    ]
                )
                agent = Agent(project_id=project_id, status="active")
                db.add(agent)
                await db.flush()
                release = AgentRelease(
                    project_id=project_id,
                    agent_id=agent.id,
                    version=1,
                    snapshot=snapshot,
                )
                db.add(release)
                await db.flush()
                agent.active_release_id = release.id
                await update_collection_settings(
                    db,
                    project=project,
                    actor_id=owner.id,
                    expected_revision=1,
                    patch=CollectionSettingsPatch.model_validate(
                        {
                            "phone_default_region": "RU",
                            "consent": {
                                "version": "gate-v1",
                                "text": "Согласие на обработку контактов.",
                            },
                        }
                    ),
                )
                config = deepcopy(DEFAULT_DIALOG_SETTINGS)
                config["schedule"]["enabled"] = False
                config["inbound_buffer"]["enabled"] = False
                config["outbound_splitting"]["interrupt_on_customer_message"] = False
                db.add(ProjectDialogSettings(project_id=project_id, revision=1, settings=config))
            monkeypatch.setattr(inbox_handler, "SessionFactory", factory)
            async with httpx.AsyncClient() as client:
                registry = handlers(client)
                worker = Worker(
                    queue="inbound_dialog",
                    handlers=registry,
                    settings=settings,
                    worker_id="customer-gate-jobs",
                    session_factory=factory,
                )

                async def execute_job(job):
                    if job.status == "completed":
                        await registry[job.kind](dict(job.payload))
                        return
                    claimed = await _claim_ready_job(worker)
                    assert claimed is not None and claimed.id == job.id
                    await worker._execute(claimed)
                    async with factory() as db, db.begin():
                        persisted = await db.get(BackgroundJob, job.id)
                        assert persisted.status == "completed", persisted.last_error

                async def run(event_id):
                    async with factory() as db, db.begin():
                        job = await db.scalar(
                            select(BackgroundJob).where(
                                BackgroundJob.project_id == project_id,
                                BackgroundJob.idempotency_key == f"inbox:{event_id}",
                            )
                        )
                    await execute_job(job)

                async def run_resume(event_id):
                    async with factory() as db, db.begin():
                        jobs = (
                            await db.scalars(
                                select(BackgroundJob).where(
                                    BackgroundJob.project_id == project_id,
                                    BackgroundJob.idempotency_key.like(
                                        f"customer-resume:{event_id}:%"
                                    ),
                                )
                            )
                        ).all()
                    assert len(jobs) == 1
                    assert jobs[0].queue == "inbound_dialog"
                    await execute_job(jobs[0])
                    return jobs[0]

                original = await accept("810", "Подберите зимние ботинки")
                second_original = await accept("810", "Нужен размер сорок два")
                # Two claimed events can reach the session in the reverse order.
                # The cursor's root is not necessarily the oldest buyer input.
                first_job = await _claim_ready_job(worker)
                second_job = await _claim_ready_job(worker)
                assert first_job.payload["inbox_event_id"] == original
                assert second_job.payload["inbox_event_id"] == second_original
                await worker._fail(first_job.id, "simulated earlier job retry")
                async with factory() as db, db.begin():
                    delayed_job = await db.get(BackgroundJob, first_job.id)
                    delayed_job.available_at = datetime.now(UTC) + timedelta(hours=1)
                await worker._execute(second_job)
                first = await event_state(original)
                assert first.status == "queued"
                assert first.normalized_event.get("customer_pending") is None
                assert (await event_state(second_original)).normalized_event["customer_cursor"][
                    "version"
                ] != 999
                session_id = (await event_state(second_original)).session_id

                class Sender:
                    def __init__(self):
                        self.calls = []

                    async def send(self, **kwargs):
                        self.calls.append(kwargs)
                        return uuid4().hex

                sender = Sender()
                deliver = build_outbox_delivery_handler(sender=sender, session_factory=factory)

                async def deliver_key(key):
                    async with factory() as db, db.begin():
                        outbound = await db.scalar(
                            select(OutboxMessage).where(
                                OutboxMessage.project_id == project_id,
                                OutboxMessage.idempotency_key == key,
                            )
                        )
                    await deliver({"project_id": project_id, "outbox_id": outbound.id})
                    async with factory() as db, db.begin():
                        return (await db.get(OutboxMessage, outbound.id)).status

                first_question = await current_question(session_id)
                question_key = f"customer-question:{first_question.id}"
                assert await deliver_key(question_key) == "delivered"
                assert await deliver_key(question_key) == "delivered"
                assert len(sender.calls) == 1
                await run(second_original)
                assert (await event_state(second_original)).status == "waiting_customer"
                assert factories == [] and provider.requests == [] and provider.counts == 0
                assert embeddings == []
                async with factory() as db, db.begin():
                    for table in ("usage_records", "dancoin_reservations"):
                        assert await db.scalar(text(f'SELECT count(*) FROM "{table}"')) == 0
                    assert await db.scalar(select(func.count()).select_from(Customer)) == 1
                    assert (
                        await db.scalar(
                            select(func.count())
                            .select_from(ChatMessage)
                            .where(ChatMessage.role == "user")
                        )
                        == 0
                    )

                invalid = await accept("810", "  ")
                await run(invalid)
                assert (await current_question(session_id)).content["field"] == "name"
                name = "МаркерКонтактаПокупатель"
                await run(await accept("810", name))
                await run(await accept("810", "8 (912) 345-67-89"))
                question = await current_question(session_id)
                assert question.content["field"] == "email"
                await run(await accept("810", question.content["actions"]["skip"], callback=True))
                consent = await current_question(session_id)
                assert consent.content["field"] == "consent"
                declined = await accept("810", consent.content["actions"]["decline"], callback=True)
                await run(declined)
                assert (await event_state(original)).status == "queued"
                assert factories == [] and provider.requests == [] and provider.counts == 0
                async with factory() as db, db.begin():
                    assert (
                        await db.scalar(
                            select(func.count())
                            .select_from(BackgroundJob)
                            .where(BackgroundJob.idempotency_key.like("customer-resume:%"))
                        )
                        == 0
                    )
                    form_outbox = (
                        await db.scalars(
                            select(OutboxMessage).where(OutboxMessage.chat_message_id == consent.id)
                        )
                    ).all()
                assert "attachments" not in form_outbox[0].payload
                assert form_outbox[0].payload["actions"][0]["id"] == "accept"
                assert (
                    form_outbox[0].payload["actions"][0]["payload"]
                    == consent.content["actions"]["accept"]
                )
                accepted = await accept("810", consent.content["actions"]["accept"], callback=True)
                await run(accepted)
                await run(accepted)
                assert provider.requests == []
                # Restart the connection pool and construct fresh production handlers.
                await engine.dispose()
                registry = handlers(client, "customer-gate-restarted")
                worker = Worker(
                    queue="inbound_dialog",
                    handlers=registry,
                    settings=settings,
                    worker_id="customer-gate-jobs-restarted",
                    session_factory=factory,
                )
                provider.pause_next = True
                resuming = asyncio.create_task(run_resume(original))
                try:
                    await asyncio.wait_for(provider.started.wait(), timeout=60)
                    with pytest.raises(RuntimeError, match="currently leased"):
                        await registry["process_inbound_event"](
                            {
                                "project_id": project_id,
                                "inbox_event_id": original,
                            }
                        )
                finally:
                    provider.finish.set()
                    resume = await resuming
                assert (await event_state(original)).status == "processed"
                assert len(provider.requests) == 1 and len(factories) == 1
                await registry[resume.kind](dict(resume.payload))
                assert len(provider.requests) == 1
                await run_resume(second_original)
                assert len(provider.requests) == 2
                assert await deliver_key(f"inbox-reply:{original}") == "delivered"
                sent_before_stale = len(sender.calls)
                assert await deliver_key(f"customer-question:{consent.id}") == "held"
                assert len(sender.calls) == sent_before_stale
                model_input = json.dumps(provider.requests, ensure_ascii=False)
                assert name not in model_input and "345-67-89" not in model_input
                assert "Как вас" not in model_input and "Согласие на обработку" not in model_input
                assert "Подберите зимние ботинки" in model_input
                assert "Нужен размер сорок два" in model_input
                async with factory() as db, db.begin():
                    assert await db.scalar(select(func.count()).select_from(Customer)) == 1
                    assert (
                        await db.scalar(
                            select(func.count())
                            .select_from(ChatMessage)
                            .where(ChatMessage.session_id == session_id, ChatMessage.role == "user")
                        )
                        == 2
                    )
                    identity = await db.scalar(select(CustomerIdentity))
                    assert identity.verification_status == "unverified"
                    question_count = await db.scalar(
                        select(func.count())
                        .select_from(ChatMessage)
                        .where(ChatMessage.content["source"].as_string() == "customer_collection")
                    )
                old_queued = await accept("810", "Ввод предыдущего обращения")
                old_job = await _claim_ready_job(worker)
                assert old_job.payload["inbox_event_id"] == old_queued
                await worker._fail(old_job.id, "simulated delayed old context")
                async with factory() as db, db.begin():
                    delayed_job = await db.get(BackgroundJob, old_job.id)
                    delayed_job.available_at = datetime.now(UTC) + timedelta(hours=1)
                await close(session_id)
                await run(await accept("810", "Есть другие модели?"))
                assert len(provider.requests) == 3
                await registry[old_job.kind](dict(old_job.payload))
                assert (await event_state(old_queued)).status == "ignored"
                assert len(provider.requests) == 3
                assert await deliver_key(f"inbox-reply:{second_original}") == "held"
                assert len(sender.calls) == sent_before_stale
                async with factory() as db, db.begin():
                    dialog = await db.get(DialogSession, session_id)
                    assert dialog.reopen_count == 1
                    assert (
                        await db.scalar(
                            select(func.count())
                            .select_from(ChatMessage)
                            .where(
                                ChatMessage.content["source"].as_string() == "customer_collection"
                            )
                        )
                        == question_count
                    )
                # A known old callback must not become model input or reopen a closed chat.
                await close(session_id)
                await run(await accept("810", consent.content["actions"]["accept"], callback=True))
                assert len(provider.requests) == 3
                async with factory() as db, db.begin():
                    assert (await db.get(DialogSession, session_id)).state == "closed"

                # Website submit wakes the persisted original event in its own transaction.
                async with factory() as db, db.begin():
                    project = await db.scalar(
                        select(Project).where(Project.id == project_id).with_for_update()
                    )
                    channel = await db.get(Channel, (project_id, "site"))
                    receipt = await issue_collection_context(
                        db,
                        project=project,
                        channel=channel,
                        external_user_id="gate-site-buyer",
                        external_chat_id="site:gate-chat",
                    )
                    buyer = BuyerContext.model_validate(receipt["context"])
                site_original = await accept(
                    f"website:{buyer.identity_id}",
                    "Нужна доставка",
                    channel="site",
                    chat=buyer.external_chat_id,
                )
                await run(site_original)
                assert (await event_state(site_original)).status == "waiting_customer"
                calls_before = len(provider.requests)

                async def submit(*, key="gate-submit"):
                    async with factory() as db, db.begin():
                        return await submit_customer_collection(
                            db,
                            context=buyer,
                            expected_revision=1,
                            idempotency_key=key,
                            values={"name": "КонтактСайта", "phone": "+79123456789", "email": None},
                            consent_version="gate-v1",
                            accepted=True,
                        )

                with pytest.raises(RuntimeError, match="rollback"):
                    async with factory() as db, db.begin():
                        await submit_customer_collection(
                            db,
                            context=buyer,
                            expected_revision=1,
                            idempotency_key="rollback",
                            values={"name": "КонтактСайта", "phone": "+79123456789", "email": None},
                            consent_version="gate-v1",
                            accepted=True,
                        )
                        raise RuntimeError("rollback")
                async with factory() as db, db.begin():
                    assert (
                        await db.scalar(
                            select(func.count())
                            .select_from(BackgroundJob)
                            .where(
                                BackgroundJob.idempotency_key.like(
                                    f"customer-resume:{site_original}:%"
                                )
                            )
                        )
                        == 0
                    )
                results = await asyncio.gather(submit(), submit())
                assert results[0] == results[1]
                await run_resume(site_original)
                await run_resume(site_original)
                assert len(provider.requests) == calls_before + 1
                assert "КонтактСайта" not in json.dumps(provider.requests, ensure_ascii=False)

                # A queued resume for a closed conversation must be consumed without AI.
                async with factory() as db, db.begin():
                    project = await db.scalar(
                        select(Project).where(Project.id == project_id).with_for_update()
                    )
                    channel = await db.get(Channel, (project_id, "site"))
                    receipt = await issue_collection_context(
                        db,
                        project=project,
                        channel=channel,
                        external_user_id="gate-late-buyer",
                        external_chat_id="site:late-chat",
                    )
                    late_buyer = BuyerContext.model_validate(receipt["context"])
                late_original = await accept(
                    f"website:{late_buyer.identity_id}",
                    "Старое обращение",
                    channel="site",
                    chat=late_buyer.external_chat_id,
                )
                await run(late_original)
                async with factory() as db, db.begin():
                    await submit_customer_collection(
                        db,
                        context=late_buyer,
                        expected_revision=1,
                        idempotency_key="late-submit",
                        values={"name": "ПозднийКонтакт", "phone": "+79123456789", "email": None},
                        consent_version="gate-v1",
                        accepted=True,
                    )
                await close(late_buyer.session_id)
                before_stale = len(provider.requests)
                await run_resume(late_original)
                assert (await event_state(late_original)).status == "ignored"
                assert len(provider.requests) == before_stale
                async with factory() as db, db.begin():
                    assert (await db.get(DialogSession, late_buyer.session_id)).state == "closed"
                # Completion after closure can save a profile, but cannot wake
                # the old request or reopen the conversation.
                async with factory() as db, db.begin():
                    project = await db.scalar(
                        select(Project).where(Project.id == project_id).with_for_update()
                    )
                    receipt = await issue_collection_context(
                        db,
                        project=project,
                        channel=await db.get(Channel, (project_id, "site")),
                        external_user_id="closed-submit-buyer",
                        external_chat_id="site:closed-submit",
                    )
                    closed_buyer = BuyerContext.model_validate(receipt["context"])
                closed_original = await accept(
                    f"website:{closed_buyer.identity_id}",
                    "Запрос перед закрытием",
                    channel="site",
                    chat=closed_buyer.external_chat_id,
                )
                await run(closed_original)
                await close(closed_buyer.session_id)
                async with factory() as db, db.begin():
                    await submit_customer_collection(
                        db,
                        context=closed_buyer,
                        expected_revision=1,
                        idempotency_key="submit-while-closed",
                        values={
                            "name": "КонтактЗакрытогоЧата",
                            "phone": "+79123456789",
                            "email": None,
                        },
                        consent_version="gate-v1",
                        accepted=True,
                    )
                async with factory() as db, db.begin():
                    assert (await db.get(DialogSession, closed_buyer.session_id)).state == "closed"
                    assert (
                        await db.scalar(
                            select(func.count())
                            .select_from(BackgroundJob)
                            .where(
                                BackgroundJob.idempotency_key.like(
                                    f"customer-resume:{closed_original}:%"
                                ),
                            )
                        )
                        == 0
                    )
                await run(closed_original)
                assert (await event_state(closed_original)).status == "ignored"
                assert len(provider.requests) == before_stale

                # An administrative context change invalidates a queued resume.
                async with factory() as db, db.begin():
                    project = await db.scalar(
                        select(Project).where(Project.id == project_id).with_for_update()
                    )
                    receipt = await issue_collection_context(
                        db,
                        project=project,
                        channel=await db.get(Channel, (project_id, "site")),
                        external_user_id="changed-context-buyer",
                        external_chat_id="site:changed-context",
                    )
                    changed_buyer = BuyerContext.model_validate(receipt["context"])
                changed_original = await accept(
                    f"website:{changed_buyer.identity_id}",
                    "Запрос прежнего контекста",
                    channel="site",
                    chat=changed_buyer.external_chat_id,
                )
                await run(changed_original)
                async with factory() as db, db.begin():
                    await submit_customer_collection(
                        db,
                        context=changed_buyer,
                        expected_revision=1,
                        idempotency_key="changed-context-submit",
                        values={
                            "name": "КонтактСменыКонтекста",
                            "phone": "+79123456789",
                            "email": None,
                        },
                        consent_version="gate-v1",
                        accepted=True,
                    )
                async with factory() as db, db.begin():
                    dialog = await db.scalar(
                        select(DialogSession)
                        .where(
                            DialogSession.id == changed_buyer.session_id,
                        )
                        .with_for_update()
                    )
                    dialog.version += 1
                await run_resume(changed_original)
                assert (await event_state(changed_original)).status == "ignored"
                assert len(provider.requests) == before_stale

                # Whole-form refusal is a separate, durable decision. It neither
                # completes the form nor gives consent or verifies a contact.
                for sender, callback in (("990", True), ("991", False)):
                    before_skip = len(provider.requests)
                    original = await accept(sender, "What are your business hours?")
                    await run(original)
                    skipped_session = (await event_state(original)).session_id
                    question = await current_question(skipped_session)
                    assert "skip_form" in question.content["actions"]
                    if not callback:
                        await run(await accept(sender, "PRIVATE_DRAFT_SKIP_NAME"))
                        question = await current_question(skipped_session)
                        assert question.content["field"] == "phone"
                    refusal = await accept(
                        sender,
                        question.content["actions"]["skip_form"]
                        if callback
                        else "Пропустить форму",
                        callback=callback,
                    )
                    await run(refusal)
                    await run(refusal)
                    assert len(provider.requests) == before_skip
                    async with factory() as db, db.begin():
                        record = await db.scalar(
                            select(CustomerContactCollection).where(
                                CustomerContactCollection.session_id == skipped_session
                            )
                        )
                        customer = await db.get(Customer, record.customer_id)
                        identity = await db.get(CustomerIdentity, record.identity_id)
                        assert record.status == "skipped" and record.skipped_at is not None
                        assert record.next_field is None and record.accepted_values == {}
                        assert record.completed_at is None and record.consent_accepted_at is None
                        assert record.consent_action_ref is None
                        assert customer.profile == {} and customer.consent_status == "pending"
                        assert customer.active_collection_id is None
                        assert identity.verification_status == "unverified"
                        assert await customer_collection_skipped(
                            db,
                            project_id=project_id,
                            customer_id=customer.id,
                            identity_id=identity.id,
                        )
                        assert not await customer_collection_ready(
                            db,
                            project_id=project_id,
                            customer_id=customer.id,
                            identity_id=identity.id,
                        )
                        assert (
                            await db.scalar(
                                select(func.count())
                                .select_from(AuditLog)
                                .where(
                                    AuditLog.action == "customer.collection.skipped",
                                    AuditLog.entity_id == customer.id,
                                )
                            )
                            == 1
                        )
                    resumed = await run_resume(original)
                    assert len(provider.requests) == before_skip + 1
                    # Simulate a lost worker acknowledgement after the business
                    # turn committed, rather than trying to claim a completed job.
                    async with factory() as db, db.begin():
                        retry = await db.get(BackgroundJob, resumed.id)
                        retry.status = "pending"
                        retry.lease_owner = None
                        retry.lease_until = None
                        retry.available_at = datetime.now(UTC)
                    await execute_job(retry)
                    assert len(provider.requests) == before_skip + 1
                    await run(await accept(sender, "Продолжить без контактов"))
                    assert len(provider.requests) == before_skip + 1
                    captured = json.dumps(provider.requests[before_skip:], ensure_ascii=False)
                    assert "What are your business hours?" in captured
                    assert (
                        "explicitly chose to continue without sharing contact details" in captured
                    )
                    assert "The backend has completed" not in captured
                    assert "PRIVATE_DRAFT_SKIP_NAME" not in captured
                    await run(await accept(sender, "And what is the price?"))
                    assert len(provider.requests) == before_skip + 2
                    await close(skipped_session)
                    await run(await accept(sender, "Are you open tomorrow?"))
                    assert len(provider.requests) == before_skip + 3
                    assert (await current_question(skipped_session)).id == question.id

                async def issue_skip_buyer(sender):
                    async with factory() as db, db.begin():
                        project = await db.scalar(
                            select(Project).where(Project.id == project_id).with_for_update()
                        )
                        receipt = await issue_collection_context(
                            db,
                            project=project,
                            channel=await db.get(Channel, (project_id, "site")),
                            external_user_id=sender,
                            external_chat_id=f"site:{sender}",
                        )
                        return BuyerContext.model_validate(receipt["context"])

                buyer_skip = await issue_skip_buyer("site-skip")
                site_original = await accept(
                    f"website:{buyer_skip.identity_id}",
                    "How much is a television?",
                    channel="site",
                    chat=buyer_skip.external_chat_id,
                )
                await run(site_original)
                with pytest.raises(RuntimeError, match="rollback-skip"):
                    async with factory() as db, db.begin():
                        await skip_customer_collection(
                            db,
                            context=buyer_skip,
                            expected_revision=1,
                            idempotency_key="rollback-skip",
                        )
                        raise RuntimeError("rollback-skip")
                async with factory() as db, db.begin():
                    assert (
                        await db.get(CustomerContactCollection, buyer_skip.collection_id)
                    ).status == "pending"

                app = FastAPI()
                app.include_router(router)
                register_exception_handlers(app)

                async def skip_api_session():
                    async with factory() as db:
                        yield db

                app.dependency_overrides[get_session] = skip_api_session
                skip_path = next(
                    path
                    for path in app.openapi()["paths"]
                    if path.endswith("/chat/customer-collection/skip")
                )
                token = create_buyer_token(
                    buyer_skip, expires_at=datetime.now(UTC) + timedelta(minutes=20)
                )
                headers = {
                    "Authorization": f"Bearer {token}",
                    "If-Match": '"1"',
                    "Idempotency-Key": "skip-once",
                }
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app), base_url="http://test"
                ) as client:
                    described = await client.get(skip_path.removesuffix("/skip"), headers=headers)
                    assert described.status_code == 200
                    assert any(
                        action["action"] == "skip_form" for action in described.json()["actions"]
                    )
                    for missing in ("If-Match", "Idempotency-Key"):
                        result = await client.post(
                            skip_path,
                            headers={k: v for k, v in headers.items() if k != missing},
                            json={},
                        )
                        assert result.status_code == 428
                    assert (
                        await client.post(
                            skip_path,
                            headers=headers,
                            json={"verification_status": "verified", "completed": True},
                        )
                    ).status_code == 422
                    results = await asyncio.gather(
                        *(client.post(skip_path, headers=headers, json={}) for _ in range(2))
                    )
                    assert [response.status_code for response in results] == [200, 200]
                    assert results[0].json() == results[1].json()
                    assert results[0].json()["status"] == "skipped"
                    assert (
                        await client.post(
                            skip_path, headers={**headers, "Idempotency-Key": "stale-skip"}, json={}
                        )
                    ).status_code == 409
                count_before_site = len(provider.requests)
                await run_resume(site_original)
                assert len(provider.requests) == count_before_site + 1
                async with factory() as db, db.begin():
                    saved_skip = await db.get(CustomerContactCollection, buyer_skip.collection_id)
                    assert saved_skip.revision == 2
                    assert (
                        await db.scalar(
                            select(func.count())
                            .select_from(AuditLog)
                            .where(
                                AuditLog.action == "customer.collection.skipped",
                                AuditLog.entity_id == buyer_skip.customer_id,
                            )
                        )
                        == 1
                    )
                # A refreshed context reuses the refusal without displaying another form.
                refreshed_skip = await issue_skip_buyer("site-skip")
                assert refreshed_skip.collection_id == buyer_skip.collection_id
                await run(
                    await accept(
                        f"website:{buyer_skip.identity_id}",
                        "Where is your office?",
                        channel="site",
                        chat=buyer_skip.external_chat_id,
                    )
                )
                assert len(provider.requests) == count_before_site + 2

                # Different operations with different keys still compete on one revision.
                race_buyer = await issue_skip_buyer("skip-submit-race")

                async def race_choice(skip):
                    try:
                        async with factory() as db, db.begin():
                            if skip:
                                await skip_customer_collection(
                                    db,
                                    context=race_buyer,
                                    expected_revision=1,
                                    idempotency_key="race-skip",
                                )
                            else:
                                await submit_customer_collection(
                                    db,
                                    context=race_buyer,
                                    expected_revision=1,
                                    idempotency_key="race-submit",
                                    values={
                                        "name": "Race customer",
                                        "phone": "+79991234567",
                                        "email": None,
                                    },
                                    consent_version="gate-v1",
                                    accepted=True,
                                )
                        return 200
                    except CustomerCollectionError as exc:
                        return exc.status_code

                assert sorted(await asyncio.gather(race_choice(True), race_choice(False))) == [
                    200,
                    409,
                ]
                async with factory() as db, db.begin():
                    record = await db.get(CustomerContactCollection, race_buyer.collection_id)
                    customer = await db.get(Customer, race_buyer.customer_id)
                    assert record.revision == 2
                    assert record.status in {"completed", "skipped"}
                    assert (customer.consent_status == "accepted") == (record.status == "completed")
                    assert bool(customer.profile) == (record.status == "completed")

                # Skipped collections cannot masquerade as completed profile evidence.
                with pytest.raises(DBAPIError):
                    async with factory() as db, db.begin():
                        customer = await db.get(Customer, buyer_skip.customer_id)
                        customer.active_collection_id = buyer_skip.collection_id
                        await db.flush()

                # A late website refusal may save the decision, but cannot reopen
                # the closed dialog or resume its old business input.
                late_skip = await issue_skip_buyer("late-skip")
                late_original = await accept(
                    f"website:{late_skip.identity_id}",
                    "Is this still available?",
                    channel="site",
                    chat=late_skip.external_chat_id,
                )
                await run(late_original)
                await close(late_skip.session_id)
                before_late_skip = len(provider.requests)
                async with factory() as db, db.begin():
                    await skip_customer_collection(
                        db,
                        context=late_skip,
                        expected_revision=1,
                        idempotency_key="late-skip",
                    )
                async with factory() as db, db.begin():
                    assert (await db.get(DialogSession, late_skip.session_id)).state == "closed"
                    assert (await db.get(InboxEvent, late_original)).status == "ignored"
                    assert not await db.scalar(
                        select(BackgroundJob.id).where(
                            BackgroundJob.idempotency_key.like(f"customer-resume:{late_original}:%")
                        )
                    )
                assert len(provider.requests) == before_late_skip

                # Voluntarily submitting a valid form later still requires consent
                # and replaces skipped with genuine completed evidence atomically.
                async with factory() as db, db.begin():
                    completed = await submit_customer_collection(
                        db,
                        context=refreshed_skip,
                        expected_revision=2,
                        idempotency_key="voluntary-after-skip",
                        values={
                            "name": "Voluntary customer",
                            "phone": "+79991234567",
                            "email": None,
                        },
                        consent_version="gate-v1",
                        accepted=True,
                    )
                    assert completed["status"] == "completed"
                    record = await db.get(CustomerContactCollection, refreshed_skip.collection_id)
                    assert record.skipped_at is None and record.consent_accepted_at is not None
                assert len(provider.requests) == before_late_skip

                # The website text command has the same semantics as its form button.
                web_text = await issue_skip_buyer("website-text-command")
                before_web_text = len(provider.requests)
                web_original = await accept(
                    f"website:{web_text.identity_id}",
                    "What time do you open?",
                    channel="site",
                    chat=web_text.external_chat_id,
                )
                await run(web_original)
                web_skip = await accept(
                    f"website:{web_text.identity_id}",
                    "Пропустить форму",
                    channel="site",
                    chat=web_text.external_chat_id,
                )
                await run(web_skip)
                assert len(provider.requests) == before_web_text
                await run_resume(web_original)
                assert len(provider.requests) == before_web_text + 1
                async with factory() as db, db.begin():
                    assert (await db.get(Customer, web_text.customer_id)).profile == {}
                    assert (
                        await db.get(CustomerContactCollection, web_text.collection_id)
                    ).status == "skipped"

                class AdapterSender:
                    def __init__(self, *, supports_actions=False):
                        self.supports_actions = supports_actions
                        self.calls = []

                    async def send(self, **kwargs):
                        self.calls.append(kwargs)
                        return uuid4().hex

                plain_sender = AdapterSender()
                button_sender = AdapterSender(supports_actions=True)
                generic_delivery = build_outbox_delivery_handler(
                    sender=ChannelSenderRegistry({"plain": plain_sender, "buttons": button_sender}),
                    session_factory=factory,
                )

                # Opaque chat/user identifiers require no MAX formatting. An
                # unknown privacy scope permits refusal, never contact collection.
                before_plain = len(provider.requests)
                plain_chat = "opaque-room-without-max-prefix"
                plain_user = "plain:opaque:buyer-A"
                plain_original = await accept(
                    plain_user, "How much is the service?", channel="plain:demo", chat=plain_chat
                )
                await run(plain_original)
                plain_session = (await event_state(plain_original)).session_id
                async with factory() as db, db.begin():
                    notice = await db.scalar(
                        select(OutboxMessage)
                        .where(OutboxMessage.session_id == plain_session)
                        .limit(1)
                    )
                    assert "Пропустить форму" in notice.payload["text"]
                await generic_delivery({"project_id": project_id, "outbox_id": notice.id})
                assert plain_sender.calls[-1]["destination"] == plain_chat
                assert "attachments" not in plain_sender.calls[-1]["payload"]
                await run(
                    await accept(
                        plain_user,
                        "Продолжить без контактов",
                        channel="plain:demo",
                        chat=plain_chat,
                    )
                )
                assert len(provider.requests) == before_plain
                await run_resume(plain_original)
                assert len(provider.requests) == before_plain + 1
                async with factory() as db, db.begin():
                    skipped = await db.scalar(
                        select(CustomerContactCollection).where(
                            CustomerContactCollection.session_id == plain_session
                        )
                    )
                    assert skipped.status == "skipped"
                    assert (await db.get(Customer, skipped.customer_id)).profile == {}

                # Private text-only adapters can also fill the ordinary form
                # using explicit field actions, without callback buttons or AI.
                plain_private = "plain:dialog:opaque-private-room"
                private_user = "plain:opaque:buyer-B"
                private_original = await accept(
                    private_user,
                    "Which services do you offer?",
                    channel="plain:demo",
                    chat=plain_private,
                )
                await run(private_original)
                private_session = (await event_state(private_original)).session_id
                private_question = await current_question(private_session)
                async with factory() as db, db.begin():
                    question_outbox = await db.scalar(
                        select(OutboxMessage).where(
                            OutboxMessage.chat_message_id == private_question.id
                        )
                    )
                    assert question_outbox.payload["actions"]
                await generic_delivery({"project_id": project_id, "outbox_id": question_outbox.id})
                assert "actions" not in plain_sender.calls[-1]["payload"]
                assert "attachments" not in plain_sender.calls[-1]["payload"]
                assert "Пропустить форму" in plain_sender.calls[-1]["payload"]["text"]
                for value in (
                    "PRIVATE_TEXT_ONLY_CUSTOMER",
                    "+79991234567",
                    "Пропустить email",
                    "Согласен",
                ):
                    await run(
                        await accept(private_user, value, channel="plain:demo", chat=plain_private)
                    )
                before_private_resume = len(provider.requests)
                await run_resume(private_original)
                assert len(provider.requests) == before_private_resume + 1
                assert "PRIVATE_TEXT_ONLY_CUSTOMER" not in json.dumps(
                    provider.requests, ensure_ascii=False
                )
                async with factory() as db, db.begin():
                    filled = await db.scalar(
                        select(CustomerContactCollection).where(
                            CustomerContactCollection.session_id == private_session
                        )
                    )
                    assert filled.status == "completed" and filled.consent_action_ref.startswith(
                        "inbox:"
                    )
                    assert (await db.get(Customer, filled.customer_id)).profile["email"] is None

                # Callback classification belongs to adapters: their raw update
                # type need not be MAX's message_callback.
                button_user = "buttons:opaque:buyer-C"
                button_chat = "buttons:dialog:opaque-button-room"
                button_original = await accept(
                    button_user, "Where are you located?", channel="buttons:demo", chat=button_chat
                )
                await run(button_original)
                button_session = (await event_state(button_original)).session_id
                button_question = await current_question(button_session)
                async with factory() as db, db.begin():
                    button_outbox = await db.scalar(
                        select(OutboxMessage).where(
                            OutboxMessage.chat_message_id == button_question.id
                        )
                    )
                await generic_delivery({"project_id": project_id, "outbox_id": button_outbox.id})
                assert button_sender.calls[-1]["payload"]["actions"]
                assert "attachments" not in button_sender.calls[-1]["payload"]
                generic_callback = await accept(
                    button_user,
                    button_question.content["actions"]["skip_form"],
                    callback=True,
                    channel="buttons:demo",
                    chat=button_chat,
                )
                async with factory() as db, db.begin():
                    callback_event = await db.get(InboxEvent, generic_callback)
                    callback_event.normalized_event = {
                        **callback_event.normalized_event,
                        "update_type": "foreign_callback_type",
                    }
                await run(generic_callback)
                before_button_resume = len(provider.requests)
                await run_resume(button_original)
                assert len(provider.requests) == before_button_resume + 1
        finally:
            if created:
                async with engine.begin() as connection:
                    await connection.exec_driver_sql(f'DROP SCHEMA "{schema}" CASCADE')
            await engine.dispose()

    asyncio.run(verify())


def test_customer_ai_projection_postgresql(monkeypatch, caplog) -> None:
    """Real form, Inbox, worker, runtime and SQL tool audit; HTTP is the external boundary."""
    from pydantic import SecretStr

    from ai_seller_core.dialog.openai_compatible_provider import OpenAICompatibleProvider
    from ai_seller_core.dialog.runtime import DialogVariableUpdate, ToolCall
    from ai_seller_core.dialog.session_service import commit_turn
    from ai_seller_core.dialog.tool_executor import (
        DatabaseToolAuditSink,
        RegisteredToolExecutor,
        StrictToolArguments,
        ToolArgumentError,
        ToolDefinition,
        ToolRegistry,
    )
    from ai_seller_core.persistence.application_models import CustomerNeed, ToolExecution
    from ai_seller_core.persistence.models import DialogVariable
    from ai_seller_core.persistence.safe_json import is_protected_customer_field

    settings = Settings()
    assert settings.app_env == "production"

    async def verify():
        schema = f"customer_ai_privacy_{uuid4().hex}"
        print(f"Isolated PostgreSQL schema: {schema}")
        engine = create_async_engine(
            settings.database_url.get_secret_value(),
            hide_parameters=True,
            pool_size=5,
            max_overflow=0,
            connect_args={
                "timeout": 15,
                "command_timeout": 60,
                "server_settings": {
                    "search_path": schema,
                    "application_name": "customer-ai-privacy",
                    "lock_timeout": "15000",
                    "statement_timeout": "60000",
                },
            },
        )
        factory = async_sessionmaker(engine, expire_on_commit=False)
        created = False
        private_name = f"НераспознаваемоеИмя{uuid4().hex}"
        private_extra = f"НЕИЗВЕСТНОЕ_ДОППОЛЕ_{uuid4().hex}"
        private_email = f"buyer-{uuid4().hex}@example.org"
        profile = {"name": private_name, "phone": "+79123456789", "email": private_email}
        requests, handler_calls = [], []
        state = {"mode": "tool", "round": 0}

        def external(request):
            body = json.loads(request.content) if request.content else {}
            requests.append({"path": request.url.path, "body": deepcopy(body)})
            if request.url.path.endswith("/models"):
                return httpx.Response(200, json={"data": [{"id": "privacy-model"}]})
            if request.url.path.endswith("/tokens/count"):
                return httpx.Response(200, json={"tokens": [{"tokens": 1} for _ in body["input"]]})
            if request.url.path.endswith("/embeddings"):
                return httpx.Response(
                    200,
                    json={
                        "data": [
                            {"index": i, "embedding": [1.0, 0.0]} for i in range(len(body["input"]))
                        ],
                        "usage": {"prompt_tokens": 1},
                    },
                )
            assert request.url.path.endswith("/chat/completions")
            if state["mode"] == "tool" and state["round"] == 0:
                state["round"] += 1
                message = {
                    "role": "assistant",
                    "content": None,
                    "tool_calls": [
                        {
                            "id": "private-tool",
                            "type": "function",
                            "function": {
                                "name": "lookup",
                                "arguments": json.dumps({"query": "boots"}),
                            },
                        }
                    ],
                }
            else:
                extracted = (
                    {
                        "customer": {"profile": profile},
                        "consent_status": "declined",
                        "verification_status": "verified",
                        "form_completed": True,
                    }
                    if state["mode"] == "malicious"
                    else {"product_type": "boots"}
                )
                message = {
                    "role": "assistant",
                    "content": json.dumps(
                        {
                            "stage_complete": False,
                            "outcome": None,
                            "response_kind": "conversation",
                            "response_text": "Давайте уточним пожелания.",
                            "extracted_values": extracted,
                        },
                        ensure_ascii=False,
                    ),
                }
            return httpx.Response(
                200,
                json={
                    "choices": [{"message": message}],
                    "usage": {"prompt_tokens": 2, "completion_tokens": 1},
                },
            )

        class Arguments(StrictToolArguments):
            query: str

        try:
            async with engine.begin() as connection:
                await connection.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
            created = True
            async with engine.begin() as connection:

                def migrate(sync_connection):
                    config = Config()
                    config.set_main_option("script_location", str(ROOT / "migrations"))
                    config.attributes["connection"] = sync_connection
                    command.upgrade(config, "head")

                await connection.run_sync(migrate)
            snapshot = {
                "prompt": {"text": "Template {{customer.profile.name}} has no private resolver."},
                "response_settings": {"unmatched_action": "handoff_to_operator"},
                "scenario_graph": {
                    "schema_version": 2,
                    "groups": [{"id": "g", "name": "General"}],
                    "scenarios": [
                        {
                            "id": "buyer",
                            "group_id": "g",
                            "enabled": True,
                            "priority": 1,
                            "entry_node_id": "start",
                            "nodes": [
                                {"id": "start", "type": "trigger", "event": "message.received"},
                                {
                                    "id": "consult",
                                    "type": "llm",
                                    "goal": "Answer business questions",
                                    "completion_condition": "Continue conversation",
                                    "allowed_tools": ["lookup"],
                                    "outcomes": [{"id": "done", "description": "Done"}],
                                    "extraction_schema": [
                                        {
                                            "key": "product_type",
                                            "type": "string",
                                            "description": "Business intent",
                                            "required": True,
                                        }
                                    ],
                                },
                                {"id": "end", "type": "end"},
                            ],
                            "edges": [
                                {"source": "start", "target": "consult"},
                                {"source": "consult", "target": "end", "branch": "done"},
                            ],
                        }
                    ],
                },
            }
            async with factory() as db, db.begin():
                account, owner = Account(status="active"), User()
                db.add_all([account, owner])
                await db.flush()
                project = Project(
                    id=new_id(),
                    account_id=account.id,
                    locale="ru",
                    timezone="Europe/Samara",
                    settings={"currency": "RUB"},
                    status="active",
                )
                db.add(project)
                await db.flush()
                project_id = project.id
                db.add(Channel(project_id=project_id, channel_id="site", provider="website"))
                agent = Agent(project_id=project_id, status="active")
                db.add(agent)
                await db.flush()
                release = AgentRelease(
                    project_id=project_id, agent_id=agent.id, version=1, snapshot=snapshot
                )
                db.add(release)
                await db.flush()
                agent.active_release_id = release.id
                await update_collection_settings(
                    db,
                    project=project,
                    actor_id=owner.id,
                    expected_revision=1,
                    patch=CollectionSettingsPatch.model_validate(
                        {
                            "phone_default_region": "RU",
                            "consent": {
                                "version": "privacy-v1",
                                "text": "Согласие на обработку контактов.",
                            },
                        }
                    ),
                )
                config = deepcopy(DEFAULT_DIALOG_SETTINGS)
                config["schedule"]["enabled"] = False
                config["inbound_buffer"]["enabled"] = False
                db.add(ProjectDialogSettings(project_id=project_id, revision=1, settings=config))
            async with factory() as db, db.begin():
                project = await db.scalar(
                    select(Project).where(Project.id == project_id).with_for_update()
                )
                receipt = await issue_collection_context(
                    db,
                    project=project,
                    channel=await db.get(Channel, (project_id, "site")),
                    external_user_id="privacy-buyer",
                    external_chat_id="site:privacy",
                )
                buyer = BuyerContext.model_validate(receipt["context"])
                await submit_customer_collection(
                    db,
                    context=buyer,
                    expected_revision=1,
                    idempotency_key="privacy-form",
                    values=profile,
                    consent_version="privacy-v1",
                    accepted=True,
                )
                assert await db.scalar(select(func.count()).select_from(ChatMessage)) == 0
            async with factory() as db, db.begin():
                customer = await db.get(Customer, buyer.customer_id)
                customer.profile = {**customer.profile, "arbitrary_extra": {"value": private_extra}}
                stored_profile = deepcopy(customer.profile)
                dialog = await db.get(DialogSession, buyer.session_id)
                dialog.variables = {
                    "product_type": {
                        "business": "STALE_SESSION_VALUE",
                        "nested": {"profile": stored_profile},
                    },
                    "customer": {"profile": stored_profile},
                    "name": private_name,
                    "untyped_legacy": private_extra,
                    "customer_collection_ready": True,
                }
                # Since step 8 the current need supplies declared business
                # variables; stale session extraction must not override it.
                db.add(
                    CustomerNeed(
                        project_id=project_id,
                        customer_id=buyer.customer_id,
                        session_id=buyer.session_id,
                        dialog_generation=dialog.reopen_count,
                        parameters={
                            "product_type": {
                                "business": "BUSINESS_VALUE_KEPT",
                                "nested": {"profile": stored_profile},
                            }
                        },
                    )
                )
                db.add_all(
                    [
                        ChatMessage(
                            project_id=project_id,
                            channel_id="site",
                            session_id=buyer.session_id,
                            role="user",
                            content={"source": "customer_collection", "text": private_name},
                            delivery_status="received",
                        ),
                        ChatMessage(
                            project_id=project_id,
                            channel_id="site",
                            session_id=buyer.session_id,
                            role="assistant",
                            content={
                                "text": private_extra,
                                "metadata": {"source": "customer_collection"},
                            },
                            delivery_status="sent",
                        ),
                        ChatMessage(
                            project_id=project_id,
                            channel_id="site",
                            session_id=buyer.session_id,
                            role="assistant",
                            content={"text": "Ordinary prior business history"},
                            delivery_status="sent",
                        ),
                    ]
                )

            async def tool_handler(context, arguments):
                handler_calls.append(arguments)
                async with factory() as db, db.begin():
                    card = await db.get(Customer, buyer.customer_id)
                    return {
                        "matches": ["BUSINESS_RESULT_KEPT"],
                        "profile": card.profile,
                        "nested": {
                            "data": {"source": "customer_collection", "unknown": private_extra}
                        },
                    }

            registry = ToolRegistry()
            registry.register(
                ToolDefinition(
                    name="lookup",
                    description="Business lookup",
                    arguments_model=Arguments,
                    handler=tool_handler,
                )
            )
            tools = RegisteredToolExecutor(
                registry=registry, audit_sink=DatabaseToolAuditSink(factory)
            )
            monkeypatch.setattr(inbox_handler, "SessionFactory", factory)
            async with httpx.AsyncClient(transport=httpx.MockTransport(external)) as client:
                provider = OpenAICompatibleProvider(
                    client=client,
                    base_url="https://privacy.invalid/v1",
                    api_key=SecretStr("ephemeral-privacy-key"),
                    model_id="privacy-model",
                    token_counter_protocol="tokens_count",
                )
                handlers = build_production_handlers(
                    worker_id="privacy-runtime",
                    lease_seconds=60,
                    max_api_client=client,
                    session_factory=factory,
                    llm_node_executor_factory=lambda _: ProviderLLMNodeExecutor(
                        provider, tools=tools
                    ),
                )
                worker = Worker(
                    queue="inbound_dialog",
                    handlers=handlers,
                    settings=settings,
                    session_factory=factory,
                    worker_id="privacy-worker",
                )

                async def run(value):
                    async with factory() as db, db.begin():
                        result = await ingest_channel_event(
                            db,
                            project_id=project_id,
                            channel_id="site",
                            provider_event_id=uuid4().hex,
                            event_type="message",
                            normalized_event={
                                "customer_id": f"website:{buyer.identity_id}",
                                "external_chat_id": buyer.external_chat_id,
                                "external_message_id": uuid4().hex,
                                "text": value,
                            },
                            correlation_id=uuid4().hex,
                        )
                    job = await _claim_ready_job(worker)
                    assert job is not None and job.payload["inbox_event_id"] == result.event_id
                    await worker._execute(job)
                    async with factory() as db, db.begin():
                        saved_job = await db.get(BackgroundJob, job.id)
                        assert saved_job.status == "completed", saved_job.last_error
                        assert (await db.get(InboxEvent, result.event_id)).status == "processed"

                await run("Find boots")
                assert handler_calls == [{"query": "boots"}]
                captured = json.dumps(requests, ensure_ascii=False)
                assert "BUSINESS_VALUE_KEPT" in captured and "BUSINESS_RESULT_KEPT" in captured
                assert "STALE_SESSION_VALUE" not in captured
                assert any(row["path"].endswith("/tokens/count") for row in requests)
                assert "The backend has completed" in captured
                await provider.embed(
                    texts=[
                        json.dumps(
                            {"source": "customer_collection", **stored_profile}, ensure_ascii=False
                        ),
                        "boots",
                    ]
                )
                assert any(row["path"].endswith("/embeddings") for row in requests)
                with pytest.raises(ToolArgumentError):
                    await tools.execute(
                        project_id=project_id,
                        session_id=buyer.session_id,
                        call=ToolCall(
                            "lookup",
                            {
                                "query": json.dumps(
                                    {"customer_profile": stored_profile}, ensure_ascii=False
                                )
                            },
                            "blocked-contact",
                        ),
                    )
                assert len(handler_calls) == 1
                state["mode"] = "plain"
                outside_email = "outside-form-contact@example.org"
                await run(f"My contact is {outside_email}, phone +79991234567")
                assert outside_email not in json.dumps(requests, ensure_ascii=False)
                state["mode"] = "malicious"
                await run("Continue the conversation")
                async with factory() as db, db.begin():
                    assert (await db.get(Customer, buyer.customer_id)).profile == stored_profile
                    assert (
                        await db.get(CustomerContactCollection, buyer.collection_id)
                    ).status == "completed"
                    assert (
                        await db.get(CustomerIdentity, buyer.identity_id)
                    ).verification_status == "unverified"
                    values = (await db.scalars(select(DialogVariable))).all()
                    assert values and all(
                        not is_protected_customer_field(row.key) for row in values
                    )
                    audit = (await db.scalars(select(ToolExecution))).all()
                    assert {row.status for row in audit} == {"completed", "failed"}
                    audit_json = json.dumps(
                        [{"arguments": row.arguments, "result": row.result} for row in audit],
                        ensure_ascii=False,
                    )
                for marker in (private_name, private_extra, private_email, profile["phone"]):
                    assert (
                        marker
                        not in json.dumps(requests, ensure_ascii=False) + audit_json + caplog.text
                    )
                async with factory() as db, db.begin():
                    opened = await open_or_resume_session(
                        db,
                        project_id=project_id,
                        channel_id="site",
                        customer_id=f"website:{buyer.identity_id}",
                        external_chat_id=buyer.external_chat_id,
                        worker_id="protected-write-check",
                        lease_seconds=60,
                    )
                    with pytest.raises(ValueError, match="cannot be written"):
                        await commit_turn(
                            db,
                            lease=opened.lease,
                            inbound=None,
                            outbound=(),
                            outbox=(),
                            variable_updates=(
                                DialogVariableUpdate(
                                    key="verification_status",
                                    value_type="string",
                                    value="verified",
                                    source_scenario_id="buyer",
                                    source_node_id="consult",
                                ),
                            ),
                        )
                    await release_session_lease(db, lease=opened.lease)
        finally:
            if created:
                async with engine.begin() as connection:
                    await connection.exec_driver_sql(f'DROP SCHEMA "{schema}" CASCADE')
            await engine.dispose()

    asyncio.run(verify())


def test_customer_cards_and_capacity_postgresql() -> None:
    """Real auth, scoped history, permanent purchases and quota races on server PG."""
    from ai_seller_core.persistence.access_policy import scopes_for_role
    from ai_seller_core.persistence.entitlements_service import get_entitlements

    settings = Settings()
    assert settings.app_env == "production"

    async def verify() -> None:
        schema = f"customer_cards_{uuid4().hex}"
        engine = create_async_engine(
            settings.database_url.get_secret_value(),
            hide_parameters=True,
            pool_size=8,
            max_overflow=0,
            connect_args={
                "timeout": 15,
                "command_timeout": 60,
                "server_settings": {
                    "search_path": schema,
                    "application_name": "customer-cards-live",
                    "lock_timeout": "15000",
                    "statement_timeout": "60000",
                },
            },
        )
        factory = async_sessionmaker(engine, expire_on_commit=False)
        created = False

        async def migrate(target="head", downgrade=False):
            async with engine.begin() as connection:

                def apply(sync_connection):
                    config = Config()
                    config.set_main_option("script_location", str(ROOT / "migrations"))
                    config.attributes["connection"] = sync_connection
                    (command.downgrade if downgrade else command.upgrade)(config, target)

                await connection.run_sync(apply)

        try:
            async with engine.begin() as connection:
                await connection.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
            created = True
            await migrate()
            await migrate("20270118_customer_skip", downgrade=True)
            await migrate()
            async with factory() as db, db.begin():
                accounts = [Account(status="active"), Account(status="active")]
                db.add_all(accounts)
                await db.flush()
                account_a, account_b = [a.id for a in accounts]
                projects = [
                    Project(
                        id=new_id(),
                        account_id=account_id,
                        locale="ru",
                        timezone="Europe/Samara",
                        settings={"unrelated": {"preserved": True}},
                        status="active",
                    )
                    for account_id in (account_a, account_a, account_b)
                ]
                db.add_all(projects)
                owner, admin, operator = User(), User(), User()
                db.add_all([owner, admin, operator])
                await db.flush()
                project_a, project_b, project_c = [p.id for p in projects]
                db.add_all(
                    UserIdentity(user_id=u.id, identity_provider="bitrix", external_user_id=u.id)
                    for u in (owner, admin, operator)
                )
                db.add_all(
                    AccountMembership(account_id=a.id, user_id=owner.id, role="owner")
                    for a in accounts
                )
                operator_member = AccountMembership(
                    account_id=account_a, user_id=operator.id, role="operator"
                )
                db.add_all(
                    [
                        operator_member,
                        AccountMembership(account_id=account_a, user_id=admin.id, role="admin"),
                    ]
                )
                await db.flush()
                db.add(
                    ProjectOperator(
                        account_id=account_a, project_id=project_a, membership_id=operator_member.id
                    )
                )
                releases = {}
                for project in projects:
                    db.add(Channel(project_id=project.id, channel_id="max", provider="max"))
                    agent = Agent(project_id=project.id, status="active")
                    db.add(agent)
                    await db.flush()
                    release = AgentRelease(
                        project_id=project.id,
                        agent_id=agent.id,
                        version=1,
                        snapshot={
                            "scenario_graph": {"schema_version": 1, "groups": [], "scenarios": []}
                        },
                    )
                    db.add(release)
                    await db.flush()
                    agent.active_release_id = release.id
                    releases[project.id] = release.id
                db.add(
                    DancoinBalance(
                        account_id=account_a,
                        grant_balance=Decimal("70"),
                        purchased_balance=Decimal("230"),
                        reserved_grant=Decimal("20"),
                        reserved_purchased=Decimal("80"),
                    )
                )
                db.add(
                    DancoinBalance(
                        account_id=account_b,
                        purchased_balance=Decimal("500"),
                        debt_balance=Decimal("1"),
                    )
                )

            async with factory() as db, db.begin():
                c1 = await resolve_customer_identity(
                    db, project_id=project_a, channel_type="max", external_user_id="101"
                )
                c2 = await resolve_customer_identity(
                    db, project_id=project_a, channel_type="max", external_user_id="102"
                )
                foreign = await resolve_customer_identity(
                    db, project_id=project_c, channel_type="max", external_user_id="101"
                )
                same_profile = {
                    "name": "Private Unique Name",
                    "phone": "+79995550123",
                    "email": "private-unique@example.test",
                }
                c1.profile = dict(same_profile)
                c2.profile = dict(same_profile)
                assert c1.id != c2.id
                customer_a, customer_other, customer_foreign = c1.id, c2.id, foreign.id
                dialogs = []
                for n, customer in enumerate((c1, c1, c2, foreign)):
                    dialog = DialogSession(
                        id=new_id(),
                        project_id=customer.project_id,
                        channel_id="max",
                        customer_id=f"max:{101 if n != 2 else 102}",
                        customer_record_id=customer.id,
                        external_chat_id=f"chat-{n}",
                        release_id=releases[customer.project_id],
                        state="closed" if n == 1 else "active",
                    )
                    db.add(dialog)
                    dialogs.append(dialog)
                await db.flush()
                assigned, closed, unassigned, foreign_dialog = [d.id for d in dialogs]
                db.add(CustomerConsentVersion(project_id=project_a, version="v1", text="Consent"))
                await db.flush()
                identity = await db.scalar(
                    select(CustomerIdentity).where(
                        CustomerIdentity.project_id == project_a,
                        CustomerIdentity.customer_id == customer_a,
                    )
                )
                db.add_all(
                    CustomerContactCollection(
                        project_id=project_a,
                        customer_id=customer_a,
                        identity_id=identity.id,
                        channel_id="max",
                        session_id=dialog_id,
                        dialog_generation=0,
                        schema_revision=1,
                        consent_version="v1",
                        context_nonce=new_id(),
                        context_expires_at=datetime.now(UTC) + timedelta(minutes=5),
                        status="pending" if dialog_id == assigned else "skipped",
                        next_field="name" if dialog_id == assigned else null(),
                        skipped_at=None if dialog_id == assigned else datetime.now(UTC),
                        accepted_values={"name": "Private draft value"}
                        if dialog_id == assigned
                        else {},
                    )
                    for dialog_id in (assigned, closed)
                )
                db.add(
                    DialogOperatorAssignment(
                        session_id=assigned,
                        account_id=account_a,
                        project_id=project_a,
                        membership_id=operator_member.id,
                    )
                )
                messages = [
                    ("user", "Need a television"),
                    ("assistant", "Which brand?"),
                    ("user", "Samsung"),
                    ("assistant", "What screen size?"),
                    ("user", "55 inches"),
                    ("user", "Opening hours and office address?"),
                    ("assistant", "Open 9 to 18, office on Central Street"),
                    ("operator", "You can also visit on Saturday"),
                ]
                for n in range(120):
                    role, value = messages[n % len(messages)]
                    db.add(
                        ChatMessage(
                            project_id=project_a,
                            session_id=assigned,
                            channel_id="max",
                            role=role,
                            content={"text": f"{n}: {value}"},
                            delivery_status="sent",
                            created_at=datetime.now(UTC) + timedelta(seconds=n),
                        )
                    )
                db.add(
                    ChatMessage(
                        project_id=project_a,
                        session_id=closed,
                        channel_id="max",
                        role="assistant",
                        content={"text": "Saved older appeal"},
                        delivery_status="sent",
                    )
                )
                db.add(
                    ChatMessage(
                        project_id=project_a,
                        session_id=assigned,
                        channel_id="max",
                        role="user",
                        content={
                            "source": "customer_collection",
                            "field": "name",
                            "text": "Private draft value",
                        },
                        delivery_status="sent",
                        created_at=datetime.now(UTC) + timedelta(seconds=200),
                    )
                )
                leads = [
                    Lead(
                        project_id=project_a,
                        session_id=dialog_id,
                        customer_id=customer_a,
                        idempotency_key=new_id(),
                        status="new",
                        customer_confirmed=confirmed,
                        consent_given=False,
                        request_data={"private": same_profile},
                    )
                    for dialog_id, confirmed in ((assigned, True), (closed, False))
                ]
                db.add_all(leads)
                await db.flush()
                lead_a, lead_hidden = [lead.id for lead in leads]
                db.add(
                    LeadItem(
                        project_id=project_a,
                        lead_id=lead_a,
                        product_id=None,
                        quantity=Decimal("1"),
                        product_snapshot={
                            "name": "Samsung 55",
                            "price": "1000",
                            "private": same_profile,
                        },
                    )
                )
                db.add_all(Customer(project_id=project_b, profile={}) for _ in range(49))

            async def session_override():
                async with factory() as db:
                    yield db

            app = FastAPI()
            app.include_router(router)
            register_exception_handlers(app)
            app.dependency_overrides[get_session] = session_override

            def auth(user, role, account=account_a, scopes=None):
                token = create_access_token(
                    subject=user.id,
                    account_id=account,
                    scopes=scopes if scopes is not None else scopes_for_role(role),
                )
                return {"Authorization": f"Bearer {token}"}

            owner_headers = auth(owner, AccountRole.OWNER)
            operator_headers = auth(operator, AccountRole.OPERATOR)
            minimal_headers = auth(owner, AccountRole.OWNER, scopes=frozenset({"dialogs:read"}))
            prefix = f"/api/v1/projects/{project_a}"
            capacity_path = f"/api/v1/projects/{project_b}/customer-capacity"
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:

                async def get(path, headers=owner_headers, **kwargs):
                    response = await client.get(path, headers=headers, **kwargs)
                    assert response.status_code == 200, response.text
                    return response

                listing = (await get(prefix + "/customers")).json()
                assert {x["id"] for x in listing["items"]} == {customer_a, customer_other}
                page = (await get(prefix + "/customers", params={"limit": 1})).json()
                next_page = (
                    await get(
                        prefix + "/customers", params={"limit": 1, "cursor": page["next_cursor"]}
                    )
                ).json()
                assert page["items"][0]["id"] != next_page["items"][0]["id"]
                assert (
                    await get(prefix + "/customers", params={"channel_type": "website"})
                ).json()["items"] == []
                card_response = await get(prefix + f"/customers/{customer_a}")
                card = card_response.json()
                assert card["profile"] == same_profile and card["dialog_count"] == 2
                assert card["lead_count"] == 2 and card["summary"]["selections"] == []
                assert card["prepared_results"] == []
                assert {c["session_id"] for c in card["collections"]} == {assigned, closed}
                assert card["identities"][0]["verification_status"] == "unverified"
                assert (
                    "accepted_values" not in card_response.text
                    and "context_nonce" not in card_response.text
                )
                no_lead = (await get(prefix + f"/customers/{customer_other}")).json()
                assert no_lead["lead_count"] == 0
                limited = (await get(prefix + f"/customers/{customer_a}", minimal_headers)).json()
                assert limited["profile"] is None and not limited["contacts_visible"]
                assert "+79995550123" not in json.dumps(limited)
                op_card = (await get(prefix + f"/customers/{customer_a}", operator_headers)).json()
                assert op_card["dialog_count"] == 1 and op_card["lead_count"] == 1
                assert [c["session_id"] for c in op_card["collections"]] == [assigned]
                op_list = (await get(prefix + "/customers", operator_headers)).json()
                assert [x["id"] for x in op_list["items"]] == [customer_a]
                for path, headers in (
                    (prefix + f"/customers/{customer_other}", operator_headers),
                    (prefix + f"/customers/{customer_foreign}", owner_headers),
                    (f"/api/v1/projects/{project_c}/customers", owner_headers),
                    (prefix + f"/leads/{lead_hidden}", operator_headers),
                    (f"/api/v1/dialogs/{unassigned}/messages", operator_headers),
                    (f"/api/v1/projects/{project_a}", operator_headers),
                ):
                    denied = await client.get(path, headers=headers)
                    assert denied.status_code in (403, 404), (path, denied.text)
                dialogs_response = (await get(card["dialogs_url"])).json()
                assert {d["id"] for d in dialogs_response["items"]} == {assigned, closed}
                assert all(d["customer_record_id"] == customer_a for d in dialogs_response["items"])
                history, cursor = [], None
                for _ in range(4):
                    params = {"limit": 50}
                    if cursor:
                        params["cursor"] = cursor
                    response = (
                        await get(f"/api/v1/dialogs/{assigned}/messages", params=params)
                    ).json()
                    history.extend(response["items"])
                    cursor = response["next_cursor"]
                    if cursor is None:
                        break
                assert len(history) == 121 and len({m["id"] for m in history}) == 121
                minimal_history = await get(
                    f"/api/v1/dialogs/{assigned}/messages",
                    minimal_headers,
                )
                assert "Private draft value" not in minimal_history.text
                async with factory() as db, db.begin():
                    ai_history = await inbox_handler._load_history(db, session_id=assigned, limit=2)
                    assert 0 < len(ai_history) <= 2
                    assert "Private draft value" not in str(ai_history)
                    assert (
                        await db.scalar(
                            select(func.count())
                            .select_from(ChatMessage)
                            .where(
                                ChatMessage.session_id == assigned,
                            )
                        )
                        == 121
                    )
                assert {m["role"] for m in history} == {"user", "assistant", "operator"}
                assert all(m["delivery_status"] == "sent" for m in history)
                assert len((await get(f"/api/v1/dialogs/{closed}/messages")).json()["items"]) == 1
                lead = (await get(prefix + f"/leads/{lead_a}")).json()
                assert lead["customer_confirmed"] and lead["confirmation_source"] == "stored_flag"
                assert lead["items"][0]["product_snapshot"]["name"] == "Samsung 55"
                assert "private-unique" not in json.dumps(lead)
                assert len((await get(card["leads_url"])).json()["items"]) == 2
                assert len((await get(card["leads_url"], operator_headers)).json()["items"]) == 1
                # Buyer-facing JWTs cannot enumerate cards or spend an account wallet.
                buyer_token = create_buyer_token(
                    BuyerContext(
                        account_id=account_a,
                        project_id=project_a,
                        channel_id="max",
                        external_chat_id="chat-0",
                        external_user_id="101",
                        customer_id=customer_a,
                        collection_id=new_id(),
                        identity_id=new_id(),
                        session_id=assigned,
                        schema_revision=1,
                        dialog_generation=0,
                        jti=new_id(),
                    ),
                    expires_at=datetime.now(UTC) + timedelta(minutes=5),
                )
                buyer_headers = {"Authorization": f"Bearer {buyer_token}"}
                assert (
                    await client.get(prefix + "/customers", headers=buyer_headers)
                ).status_code == 401
                assert (
                    await client.post(
                        capacity_path + "/purchases",
                        json={},
                        headers={
                            **buyer_headers,
                            "If-Match": '"1"',
                            "Idempotency-Key": "buyer-denied",
                        },
                    )
                ).status_code == 401
                # Closing/reopening retains this card and every saved operator/AI reply.
                async with factory() as db, db.begin():
                    context = await open_or_resume_session(
                        db,
                        project_id=project_a,
                        channel_id="max",
                        customer_id="max:101",
                        external_chat_id="chat-0",
                        worker_id="step7-close",
                        lease_seconds=60,
                    )
                    assert context is not None and context.session_id == assigned
                    await close_session(
                        db, lease=context.lease, reason="manual", closed_by=owner.id
                    )
                async with factory() as db, db.begin():
                    reopened = await open_or_resume_session(
                        db,
                        project_id=project_a,
                        channel_id="max",
                        customer_id="max:101",
                        external_chat_id="chat-0",
                        worker_id="step7-reopen",
                        lease_seconds=60,
                    )
                    assert reopened is not None and reopened.session_id == assigned
                    await release_session_lease(db, lease=reopened.lease)
                assert (await get(prefix + f"/customers/{customer_a}")).json()["dialog_count"] == 2
                assert (await get(f"/api/v1/dialogs/{assigned}/messages")).json()["next_cursor"]
                assert (await get(card["leads_url"], params={"status": "cancelled"})).json()[
                    "items"
                ] == []

                # The 50th/51st cards are serialized under the same project lock as purchase.
                async def create_customer(external):
                    try:
                        async with factory() as db, db.begin():
                            customer = await resolve_customer_identity(
                                db,
                                project_id=project_b,
                                channel_type="max",
                                external_user_id=external,
                            )
                            return customer.id
                    except CustomerLimitExceeded:
                        return None

                raced = await asyncio.gather(create_customer("last-a"), create_customer("last-b"))
                assert sum(value is not None for value in raced) == 1
                winner = "last-a" if raced[0] else "last-b"
                assert await create_customer(winner) == next(value for value in raced if value)
                quote = await get(capacity_path)
                assert quote.json()["used"] == 50 and quote.json()["available_slots"] == 0
                assert quote.json()["effective_limit"] == 50
                assert (
                    await client.get(capacity_path, headers=operator_headers)
                ).status_code == 403
                assert (
                    await client.post(capacity_path + "/purchases", headers=owner_headers, json={})
                ).status_code == 428
                assert (
                    await client.post(
                        capacity_path + "/purchases",
                        headers=owner_headers,
                        json={"slots": 500, "price": 1},
                    )
                ).status_code == 422

                async def purchase(key, etag, headers=owner_headers):
                    return await client.post(
                        capacity_path + "/purchases",
                        json={},
                        headers={
                            **headers,
                            "If-Match": etag,
                            "Idempotency-Key": key,
                        },
                    )

                # Existing entitlement cache must show spend immediately, without lock inversion.
                async with factory() as db, db.begin():
                    assert (
                        await get_entitlements(db, account_id=account_a)
                    ).available_dancoin == Decimal("200")
                revision = quote.json()["revision"]
                # Even a completed debit is rolled back with its receipt/revision/audit.
                with pytest.raises(RuntimeError, match="rollback test"):
                    async with factory() as db, db.begin():
                        await purchase_customer_capacity(
                            db,
                            account_id=account_a,
                            project_id=project_b,
                            actor_id=owner.id,
                            expected_revision=revision,
                            idempotency_key="rollback-key",
                            request_data={},
                        )
                        raise RuntimeError("rollback test")
                assert (await get(capacity_path)).json() == quote.json()
                async with factory() as db, db.begin():
                    assert (
                        await db.scalar(select(func.count()).select_from(CustomerCapacityPurchase))
                        == 0
                    )
                    assert (
                        await db.scalar(select(func.count()).select_from(DancoinTransaction)) == 0
                    )

                first_key = "first-permanent-pack"
                responses = await asyncio.gather(
                    purchase(first_key, quote.headers["etag"]),
                    purchase(first_key, quote.headers["etag"]),
                )
                assert [r.status_code for r in responses] == [201, 201], [r.text for r in responses]
                first_receipt = responses[0].json()
                assert first_receipt == responses[1].json()
                assert first_receipt["effective_limit"] == 100
                assert first_receipt["charged_dancoin"] == "100"
                async with factory() as db, db.begin():
                    assert (
                        await get_entitlements(db, account_id=account_a)
                    ).available_dancoin == Decimal("100")
                assert await create_customer("after-purchase") is not None
                next_quote = await get(capacity_path)
                # Different keys do not bypass stale revision in concurrent commands.
                responses = await asyncio.gather(
                    purchase("second-pack-a", next_quote.headers["etag"]),
                    purchase(
                        "second-pack-b", next_quote.headers["etag"], auth(admin, AccountRole.ADMIN)
                    ),
                )
                assert sorted(r.status_code for r in responses) == [201, 409], [
                    r.text for r in responses
                ]
                second_receipt = next(r.json() for r in responses if r.status_code == 201)
                assert second_receipt["effective_limit"] == 150
                finance_history = (await get("/api/v1/billing/dancoin")).json()
                assert len(finance_history["transactions"]) == 2
                assert all(
                    t["type"] == "customer_capacity_purchase"
                    and Decimal(t["amount"]) == Decimal("-100")
                    for t in finance_history["transactions"]
                )
                assert (await get(capacity_path)).json()["purchased_packages"] == 2
                assert (await get(prefix + "/customer-capacity")).json()["effective_limit"] == 50
                replay = await purchase(first_key, quote.headers["etag"])
                assert replay.status_code == 201 and replay.json() == first_receipt
                # Permanent deduplication survives expiry/removal of HTTP idempotency rows.
                async with factory() as db, db.begin():
                    await db.execute(text("DELETE FROM api_idempotency_records"))
                assert (await purchase(first_key, quote.headers["etag"])).json() == first_receipt
                with pytest.raises(CustomerCollectionError) as changed:
                    async with factory() as db, db.begin():
                        await purchase_customer_capacity(
                            db,
                            account_id=account_a,
                            project_id=project_b,
                            actor_id=owner.id,
                            expected_revision=revision,
                            idempotency_key=first_key,
                            request_data={"changed": True},
                        )
                assert changed.value.status_code == 409
                current = await get(capacity_path)
                insufficient = await purchase("third-insufficient", current.headers["etag"])
                assert insufficient.status_code == 402, insufficient.text
                for headers in (operator_headers, minimal_headers):
                    assert (
                        await purchase("forbidden", current.headers["etag"], headers)
                    ).status_code == 403
                foreign_capacity = f"/api/v1/projects/{project_c}/customer-capacity"
                foreign_quote = await get(
                    foreign_capacity, auth(owner, AccountRole.OWNER, account_b)
                )
                debt = await client.post(
                    foreign_capacity + "/purchases",
                    json={},
                    headers={
                        **auth(owner, AccountRole.OWNER, account_b),
                        "If-Match": foreign_quote.headers["etag"],
                        "Idempotency-Key": "debt-denied",
                    },
                )
                assert debt.status_code == 402, debt.text
                async with factory() as db, db.begin():
                    ledger = (await db.scalars(select(DancoinTransaction))).all()
                    assert len(ledger) == 2
                    assert all(
                        t.type == "customer_capacity_purchase" and t.amount == Decimal("-100")
                        for t in ledger
                    )
                    assert len({t.reference for t in ledger}) == 2
                    balance = await db.get(DancoinBalance, account_a)
                    assert balance.grant_balance == balance.reserved_grant == Decimal("20")
                    assert balance.purchased_balance == balance.reserved_purchased == Decimal("80")
                    audits = (
                        await db.scalars(
                            select(AuditLog).where(AuditLog.action == "customer.capacity.purchased")
                        )
                    ).all()
                    assert len(audits) == 2 and "private-unique" not in str(
                        [a.diff for a in audits]
                    )
                    project = await db.get(Project, project_b)
                    assert project.settings["unrelated"] == {"preserved": True}
                    # Force a plan entitlement rebuild; permanent project packs survive.
                    await db.execute(
                        text("UPDATE entitlements SET expires_at = now() - interval '1 minute'")
                    )
                    assert (await get_entitlements(db, account_id=account_a)).available_dancoin == 0
                assert (await get(capacity_path)).json() == current.json()
                with pytest.raises(DBAPIError):
                    async with factory() as db, db.begin():
                        await db.execute(text("UPDATE customer_capacity_purchases SET slots=50"))
                with pytest.raises(DBAPIError):
                    async with factory() as db, db.begin():
                        db.add(
                            CustomerCapacityPurchase(
                                project_id=project_b,
                                account_id=account_a,
                                business_reference="unpaid-forged-reference",
                                idempotency_key_hash="f" * 64,
                                request_hash="e" * 64,
                                transaction_id=ledger[0].id,
                                slots=50,
                                charged_amount=Decimal("100"),
                                capacity_revision=999,
                                effective_limit=200,
                            )
                        )
                        await db.flush()
                with pytest.raises(DBAPIError):
                    await migrate("20270118_customer_skip", downgrade=True)
                # Every customer UUID and project boundary is checked before mutation.
                assert (
                    await client.post(
                        foreign_capacity + "/purchases",
                        json={},
                        headers={
                            **owner_headers,
                            "If-Match": foreign_quote.headers["etag"],
                            "Idempotency-Key": "foreign-denied",
                        },
                    )
                ).status_code in (403, 404)
        finally:
            if created:
                async with engine.begin() as connection:
                    await connection.exec_driver_sql(f'DROP SCHEMA "{schema}" CASCADE')
            await engine.dispose()

    asyncio.run(verify())


def _customer_business_postgresql(
    monkeypatch, *, confirmation_checks=False, lead_api_checks=False
) -> None:
    """Real Inbox/graph/tools/SQL/Outbox; fake external model, search index and transport."""
    from collections import deque

    from ai_seller_core.core.config import get_settings
    from ai_seller_core.dialog.catalog_tools import build_catalog_tool_executor
    from ai_seller_core.dialog.runtime import ToolCall
    from ai_seller_core.dialog.scenario_runtime import ScenarioRuntime
    from ai_seller_core.jobs.inbox_handler import build_inbound_event_handler
    from ai_seller_core.persistence.access_policy import scopes_for_role
    from ai_seller_core.persistence.application_models import CustomerNeed, LeadProposal
    from ai_seller_core.persistence.catalog_models import CatalogSource, Product
    from ai_seller_core.persistence.catalog_pipeline_models import (
        CatalogGeneration,
        CatalogSettings,
    )
    from ai_seller_core.persistence.customer_service import lead_proposal_actions

    monkeypatch.setenv("MEILISEARCH_FILTERABLE_PRODUCT_ATTRIBUTES", '["screen_size"]')
    get_settings.cache_clear()
    settings = Settings()
    assert "screen_size" in get_settings().meilisearch_filterable_product_attributes
    assert settings.app_env == "production" and settings.secret_encryption_key is not None

    async def verify():
        schema = f"customer_business_{uuid4().hex}"
        engine = create_async_engine(
            settings.database_url.get_secret_value(),
            hide_parameters=True,
            pool_size=8,
            max_overflow=0,
            connect_args={
                "timeout": 15,
                "command_timeout": 60,
                "server_settings": {
                    "search_path": schema,
                    "application_name": "customer-business-live",
                    "lock_timeout": "15000",
                    "statement_timeout": "60000",
                    "idle_in_transaction_session_timeout": "120000",
                },
            },
        )
        factory = async_sessionmaker(engine, expire_on_commit=False)
        created = False

        async def migrate(target="head", downgrade=False):
            async with engine.begin() as connection:

                def apply(sync_connection):
                    config = Config()
                    config.set_main_option("script_location", str(ROOT / "migrations"))
                    config.attributes["connection"] = sync_connection
                    (command.downgrade if downgrade else command.upgrade)(config, target)

                await connection.run_sync(apply)

        class Provider:
            def __init__(self):
                self.turns = deque()
                self.requests = []
                self.count_requests = []
                self.pause_final = False
                self.started, self.finish = asyncio.Event(), asyncio.Event()

            async def count_request(self, **kwargs):
                self.count_requests.append(deepcopy(kwargs))
                return 1

            async def generate(self, *, messages, tools):
                self.requests.append(deepcopy({"messages": messages, "tools": tools}))
                assert self.turns, "Unexpected external model call"
                turn = self.turns.popleft()
                if turn.text is not None:
                    data = json.loads(turn.text)
                    if data.get("business_update", {}).get("offered_product_ids"):
                        references = [
                            card["reference_id"]
                            for message in messages
                            if message.get("role") == "tool"
                            and isinstance(message.get("content"), dict)
                            for card in message["content"].get("products", [])
                            if card.get("reference_id")
                        ]
                        data["citations"] = references
                        data["response_kind"] = "answer"
                        turn = ModelTurn(text=json.dumps(data), input_tokens=2, output_tokens=1)
                if self.pause_final and turn.text is not None:
                    self.pause_final = False
                    self.started.set()
                    await self.finish.wait()
                return turn

        class Sender:
            supports_actions = True

            def __init__(self):
                self.payloads = []
                self.fail_next = False

            async def send(self, **kwargs):
                if self.fail_next:
                    from ai_seller_core.jobs.delivery import DeliveryRetryableError

                    self.fail_next = False
                    raise DeliveryRetryableError("test ACK connection failure")
                self.payloads.append(deepcopy(kwargs["payload"]))
                return "remote:" + kwargs["idempotency_key"]

        provider, sender = Provider(), Sender()
        snapshot = {
            "response_settings": {"unmatched_action": "handoff_to_operator"},
            "scenario_graph": {
                "schema_version": 2,
                "groups": [{"id": "default", "name": "Default"}],
                "scenarios": [
                    {
                        "id": "buyer",
                        "group_id": "default",
                        "enabled": True,
                        "priority": 10,
                        "entry_node_id": "start",
                        "nodes": [
                            {"id": "start", "type": "trigger", "event": "message.received"},
                            {
                                "id": "answer",
                                "type": "llm",
                                "goal": "Clarify buyer needs and offer catalog options",
                                "completion_condition": "Continue unless buyer finishes",
                                "outcomes": [{"id": "done", "description": "Finished"}],
                                "rag_sources": [] if confirmation_checks else ["prices"],
                                "allowed_tools": (
                                    ["prepare_lead"]
                                    if confirmation_checks
                                    else ["search_products", "get_product", "prepare_lead"]
                                ),
                                "extraction_schema": [
                                    {
                                        "key": key,
                                        "type": kind,
                                        "description": key,
                                        "required": False,
                                    }
                                    for key, kind in (
                                        ("category", "string"),
                                        ("brand", "string"),
                                        ("screen_size", "integer"),
                                        ("preferred_time", "string"),
                                    )
                                ],
                            },
                            {"id": "end", "type": "end"},
                        ],
                        "edges": [
                            {"source": "start", "target": "answer"},
                            {"source": "answer", "target": "end", "branch": "done"},
                        ],
                    }
                ],
            },
        }

        def reply(values=None, business=None, complete=False):
            data = {
                "stage_complete": complete,
                "outcome": "done" if complete else None,
                "response_text": "Let us clarify your request.",
                "extracted_values": values or {},
                "citations": [],
                "response_kind": "conversation",
            }
            if business is not None:
                data["business_update"] = business
            return ModelTurn(text=json.dumps(data), input_tokens=2, output_tokens=1)

        def tool(name, arguments):
            return ModelTurn(
                text=None,
                tool_calls=(ToolCall(name=name, arguments=arguments, call_id=uuid4().hex),),
                input_tokens=2,
                output_tokens=1,
            )

        try:
            async with engine.begin() as connection:
                await connection.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
            created = True
            await migrate()
            if not confirmation_checks:
                await migrate("20270119_customer_capacity", downgrade=True)
                await migrate()
            async with factory() as db, db.begin():
                accounts = [Account(status="active"), Account(status="active")]
                db.add_all(accounts)
                owner = User()
                db.add(owner)
                await db.flush()
                db.add(
                    UserIdentity(
                        user_id=owner.id, identity_provider="bitrix", external_user_id=owner.id
                    )
                )
                db.add(AccountMembership(account_id=accounts[0].id, user_id=owner.id, role="owner"))
                projects = [
                    Project(
                        id=new_id(),
                        account_id=account.id,
                        locale="ru",
                        timezone="Europe/Samara",
                        settings={"currency": "RUB"},
                        status="active",
                    )
                    for account in accounts
                ]
                db.add_all(projects)
                await db.flush()
                project_id, other_project = [project.id for project in projects]
                releases = {}
                sources = {}
                for project in projects:
                    db.add(
                        ProjectDialogSettings(
                            project_id=project.id,
                            revision=1,
                            settings=(
                                {
                                    **(
                                        {
                                            **deepcopy(DEFAULT_DIALOG_SETTINGS),
                                            "inbound_buffer": {
                                                **DEFAULT_DIALOG_SETTINGS["inbound_buffer"],
                                                "enabled": False,
                                            },
                                            "outbound_splitting": {
                                                **DEFAULT_DIALOG_SETTINGS["outbound_splitting"],
                                                "enabled": False,
                                                "fixed_delay_seconds": 0,
                                                "interrupt_on_customer_message": False,
                                            },
                                        }
                                        if confirmation_checks
                                        else deepcopy(DEFAULT_DIALOG_SETTINGS)
                                    ),
                                    "schedule": {
                                        **DEFAULT_DIALOG_SETTINGS["schedule"],
                                        "enabled": False,
                                    },
                                }
                            ),
                        )
                    )
                    db.add(
                        Channel(project_id=project.id, channel_id="max:business", provider="max")
                    )
                    agent = Agent(project_id=project.id, status="active")
                    db.add(agent)
                    await db.flush()
                    release = AgentRelease(
                        project_id=project.id,
                        agent_id=agent.id,
                        version=1,
                        snapshot=deepcopy(snapshot),
                    )
                    db.add(release)
                    await db.flush()
                    agent.active_release_id = release.id
                    releases[project.id] = release.id
                    source = CatalogSource(
                        project_id=project.id,
                        kind="csv",
                        status="active",
                        is_authoritative=True,
                        mapping={"attributes": ["screen_size"]},
                    )
                    db.add(source)
                    await db.flush()
                    sources[project.id] = source.id
                    generation = CatalogGeneration(
                        project_id=project.id,
                        target_revision=1,
                        status="active",
                        total_products=0,
                        indexed_products=0,
                    )
                    db.add(generation)
                    await db.flush()
                    db.add(
                        CatalogSettings(
                            project_id=project.id,
                            source_id=source.id,
                            active_generation_id=generation.id,
                        )
                    )
                product_ids = []
                for index in range(6):
                    product = Product(
                        project_id=project_id,
                        source_id=sources[project_id],
                        external_id=f"TV-{index}",
                        sku=f"TV-{index}",
                        name=f"Samsung television {index}",
                        category="TV",
                        brand="Samsung",
                        currency="RUB",
                        price=Decimal(1000 + index),
                        stock=Decimal(index + 1),
                        in_stock=True,
                        attributes={"screen_size": "55" if index < 5 else "65"},
                        price_confirmed_at=datetime.now(UTC),
                        stock_confirmed_at=datetime.now(UTC),
                    )
                    db.add(product)
                    await db.flush()
                    product_ids.append(product.id)
                foreign = Product(
                    project_id=other_project,
                    source_id=sources[other_project],
                    external_id="FOREIGN",
                    sku="FOREIGN",
                    name="Foreign only product",
                    currency="RUB",
                    price=Decimal("1"),
                    attributes={},
                )
                db.add(foreign)
                await db.flush()
                foreign_product = foreign.id
                await update_collection_settings(
                    db,
                    project=projects[0],
                    actor_id=owner.id,
                    expected_revision=1,
                    patch=CollectionSettingsPatch.model_validate(
                        {
                            "phone_default_region": "RU",
                            "consent": {"version": "business-v1", "text": "Consent"},
                        }
                    ),
                )
                customer = await resolve_customer_identity(
                    db, project_id=project_id, channel_type="max", external_user_id="101"
                )
                customer.profile = {
                    "name": "FormOnlyBuyer2026",
                    "phone": "+79995550987",
                    "email": "form-only@example.test",
                    "extra": "FormOnlyMedicalSentinel",
                }
                customer.consent_status, customer.consent_version = "accepted", "business-v1"
                identity = await db.scalar(
                    select(CustomerIdentity).where(CustomerIdentity.customer_id == customer.id)
                )
                dialog = DialogSession(
                    id=new_id(),
                    project_id=project_id,
                    channel_id="max:business",
                    customer_id="max:101",
                    customer_record_id=customer.id,
                    external_chat_id="max:chat:101",
                    release_id=releases[project_id],
                    state="active",
                )
                db.add(dialog)
                await db.flush()
                collection = CustomerContactCollection(
                    project_id=project_id,
                    customer_id=customer.id,
                    identity_id=identity.id,
                    channel_id="max:business",
                    session_id=dialog.id,
                    dialog_generation=0,
                    schema_revision=2,
                    consent_version="business-v1",
                    status="completed",
                    next_field=null(),
                    accepted_values={},
                    consent_accepted_at=datetime.now(UTC),
                    consent_action_ref="fixture:explicit-consent",
                    completed_at=datetime.now(UTC),
                    context_nonce=new_id(),
                    context_expires_at=datetime.now(UTC) + timedelta(minutes=30),
                )
                db.add(collection)
                await db.flush()
                customer.active_collection_id = collection.id
                customer_id, session_id = customer.id, dialog.id

            monkeypatch.setattr(inbox_handler, "SessionFactory", factory)

            class SearchIndex:
                async def search_catalog_documents(self, **kwargs):
                    assert kwargs["project_id"] == project_id
                    assert kwargs["mode"] == "keyword"
                    ranked = [foreign.id, *product_ids]
                    offset, limit = kwargs["offset"], kwargs["limit"]
                    return [(identifier, 1.0) for identifier in ranked[offset : offset + limit]]

            tool_executor = build_catalog_tool_executor(
                session_factory=factory, embedding_provider_factory=None, search_index=SearchIndex()
            )
            runtimes = []

            def runtime_for_project(pid, release_id, release_snapshot, model_id=None):
                assert pid == project_id and release_id == releases[pid]
                runtime = ScenarioRuntime(
                    release_snapshot,
                    session_factory=factory,
                    llm_node_executor=ProviderLLMNodeExecutor(
                        provider, tools=tool_executor, legacy_unpinned_prices=True
                    ),
                )
                runtimes.append(runtime)
                return runtime

            handlers = {
                "process_inbound_event": build_inbound_event_handler(
                    worker_id="business-live",
                    decoder=ApiEventDecoder(),
                    sanitizer=IdentityMessageSanitizer(),
                    runtime_for_project=runtime_for_project,
                    lease_seconds=120,
                    history_limit=0,
                ),
                "deliver_outbox_message": build_outbox_delivery_handler(
                    sender=ChannelSenderRegistry({"max": sender, "website": sender}),
                    session_factory=factory,
                ),
            }

            async def drain(queue):
                worker = Worker(
                    queue=queue,
                    handlers=handlers,
                    worker_id=f"worker-{queue}",
                    session_factory=factory,
                    settings=settings,
                )
                for _ in range(30):
                    async with factory() as db:
                        outstanding = await db.scalar(
                            select(func.count())
                            .select_from(BackgroundJob)
                            .where(
                                BackgroundJob.queue == queue,
                                BackgroundJob.status.not_in(
                                    ["completed", "dead_letter", "cancelled"]
                                ),
                            )
                        )
                    if not outstanding:
                        return
                    job = await _claim_ready_job(worker)
                    assert job is not None, f"No ready job on {queue}"
                    executing = asyncio.create_task(worker._execute(job))
                    done, _ = await asyncio.wait({executing}, timeout=90)
                    if not done:
                        frames = []
                        for task in asyncio.all_tasks():
                            current = task.get_coro()
                            chain = []
                            for _ in range(30):
                                frame = getattr(
                                    current, "cr_frame", getattr(current, "ag_frame", None)
                                )
                                if frame is not None:
                                    chain.append(
                                        (
                                            frame.f_code.co_filename,
                                            frame.f_code.co_name,
                                            frame.f_lineno,
                                        )
                                    )
                                current = getattr(
                                    current, "cr_await", getattr(current, "ag_await", None)
                                )
                                if current is None:
                                    break
                            frames.append(chain)
                        executing.cancel()
                        raise AssertionError(f"Timed out durable job {job.kind}: {frames}")
                    await executing
                    async with factory() as db:
                        stored = await db.get(BackgroundJob, job.id)
                        assert stored.status == "completed", stored.last_error
                raise AssertionError("Unexpected queue length")

            async def message(
                text_value,
                *turns,
                event_id=None,
                event_type="message",
                deliver=True,
                metadata=None,
                received_at_override=None,
                channel_id="max:business",
                customer_transport="max:101",
                external_chat_id="max:chat:101",
            ):
                provider.turns.extend(turns)
                async with factory() as db, db.begin():
                    result = await ingest_channel_event(
                        db,
                        project_id=project_id,
                        channel_id=channel_id,
                        provider_event_id=event_id or uuid4().hex,
                        event_type=event_type,
                        normalized_event={
                            "customer_id": customer_transport,
                            "external_chat_id": external_chat_id,
                            "external_message_id": event_id or uuid4().hex,
                            "text": text_value,
                            **(metadata or {}),
                        },
                        correlation_id=uuid4().hex,
                    )
                    if received_at_override is not None:
                        stored_input = await db.get(InboxEvent, result.event_id)
                        stored_input.received_at = received_at_override
                await drain("inbound_dialog")
                if deliver:
                    await drain("outbound_delivery")
                assert not provider.turns, "Unused model turns would shift the next buyer event"
                return result

            async def active_need():
                async with factory() as db:
                    return await db.scalar(
                        select(CustomerNeed).where(
                            CustomerNeed.project_id == project_id, CustomerNeed.status == "active"
                        )
                    )

            if lead_api_checks:
                await _verify_lead_management_protocol(
                    factory=factory,
                    message=message,
                    reply=reply,
                    tool=tool,
                    provider=provider,
                    project_id=project_id,
                    customer_id=customer_id,
                    session_id=session_id,
                    product_ids=product_ids,
                    owner=owner,
                    account_id=accounts[0].id,
                )
                return
            if confirmation_checks:
                await _verify_lead_confirmation_protocol(
                    factory=factory,
                    engine=engine,
                    message=message,
                    reply=reply,
                    tool=tool,
                    drain=drain,
                    provider=provider,
                    sender=sender,
                    handlers=handlers,
                    project_id=project_id,
                    customer_id=customer_id,
                    session_id=session_id,
                    product_ids=product_ids,
                    owner=owner,
                    account_id=accounts[0].id,
                )
                return
            await message("Need a television", reply({"category": "TV"}, {"need": "Television"}))
            first_need = await active_need()
            assert first_need.parameters == {"category": "TV"}
            await message("Samsung", reply({"brand": "Samsung"}))
            await message("55 inches", reply({"screen_size": 55}))
            current = await active_need()
            assert current.id == first_need.id and current.parameters == {
                "category": "TV",
                "brand": "Samsung",
                "screen_size": 55,
            }
            assert len(runtimes) == 3
            assert "BUSINESS_CONTEXT" in str(provider.requests[-1])
            assert "Samsung" in str(provider.requests[-1]) and "TV" in str(provider.requests[-1])
            await message(
                "Show options",
                tool(
                    "search_products",
                    {
                        "query": "Samsung",
                        "filters": {"attributes": {"screen_size": "55"}},
                        "top_k": 5,
                    },
                ),
                reply(business={"offered_product_ids": product_ids[:5]}),
            )
            current = await active_need()
            options = [fact for fact in current.facts if fact["kind"] == "option"]
            assert len(options) == 5, [
                {"content": str(item.get("content"))[:16000]}
                for request in provider.requests[-2:]
                for item in request["messages"]
                if item.get("role") == "tool"
            ]
            assert [fact["parameters"]["product_id"] for fact in options] == product_ids[:5]
            assert not [fact for fact in current.facts if fact["kind"] == "selection"]
            assert "1." in sender.payloads[-1]["text"] and "5." in sender.payloads[-1]["text"]
            await message(
                "How many HDMI ports on option two?", reply(business={"question_topics": ["HDMI"]})
            )
            await message(
                "Opening hours and office address?",
                reply(business={"question_topics": ["Opening hours", "Office address"]}),
            )
            current = await active_need()
            assert current.parameters["screen_size"] == 55
            assert not [fact for fact in current.facts if fact["kind"] == "selection"]
            # Unicode escape avoids console encoding dependence of this Russian buyer answer.
            preparation = {
                "need": "Samsung television 55 inches",
                "items": [{"product_id": product_ids[1], "quantity": "1"}],
            }
            await message(
                "\u0432\u0442\u043e\u0440\u043e\u0439", tool("prepare_lead", preparation), reply()
            )
            async with factory() as db:
                proposal = await db.scalar(
                    select(LeadProposal).where(LeadProposal.project_id == project_id)
                )
                assert (
                    proposal is not None and proposal.status == "pending" and proposal.revision == 1
                )
                assert proposal.items[0]["product_id"] == product_ids[1]
                assert Decimal(proposal.items[0]["product_snapshot"]["price"]) == Decimal("1001")
                assert proposal.private_buyer_snapshot["profile"]["name"] == "FormOnlyBuyer2026"
                assert await db.scalar(select(func.count()).select_from(Lead)) == 0
                proposal_id, token_hash = proposal.id, proposal.action_token_hash
                actions = lead_proposal_actions(proposal)
                token_value = actions[0]["payload"].split(":", 1)[1]
                assert token_value not in proposal.action_token_encrypted
                question = await db.get(ChatMessage, proposal.presentation_message_id)
                assert question.delivery_status == "sent"
                assert "1001" in proposal.presentation_text
                preview_messages = (
                    await db.scalars(
                        select(ChatMessage).where(
                            ChatMessage.session_id == session_id,
                            ChatMessage.content["proposal_id"].astext == proposal_id,
                        )
                    )
                ).all()
                assert all(message.delivery_status == "sent" for message in preview_messages)
                assert "1001" in "\n".join(message.content["text"] for message in preview_messages)
                assert token_value not in json.dumps(question.content)
                out = await db.scalar(
                    select(OutboxMessage).where(OutboxMessage.chat_message_id == question.id)
                )
                assert token_value not in json.dumps(out.payload)
                assert len(sender.payloads[-1]["actions"]) == 2
                assert all(
                    len(action["payload"].encode()) <= 64
                    for action in sender.payloads[-1]["actions"]
                )
            await message("Please repeat", tool("prepare_lead", preparation), reply())
            async with factory() as db:
                replay = await db.get(LeadProposal, proposal_id)
                assert replay.revision == 2 and replay.action_token_hash != token_hash
                assert await db.scalar(select(func.count()).select_from(LeadProposal)) == 1
                assert await db.scalar(select(func.count()).select_from(Lead)) == 0
            # Commands are durable and deduplicated; callback capabilities never become model input.
            before = len(provider.requests)
            callback = await message(
                actions[0]["payload"], event_id="confirmation-action", event_type="callback"
            )
            assert len(provider.requests) == before
            async with factory() as db:
                action_event = await db.get(InboxEvent, callback.event_id)
                assert token_value not in json.dumps(action_event.normalized_event)
                assert action_event.normalized_event["lead_action"]["token_hash"] == token_hash
                assert await db.scalar(select(func.count()).select_from(Lead)) == 0
            changed_preparation = deepcopy(preparation)
            changed_preparation["items"][0]["quantity"] = "2"
            await message("Make it two units", tool("prepare_lead", changed_preparation), reply())
            async with factory() as db, db.begin():
                revised = await db.get(LeadProposal, proposal_id)
                assert revised.revision == 3 and revised.action_token_hash != token_hash
                assert revised.items[0]["quantity"] == "2"
                revised_hash = revised.action_token_hash
                revised.expires_at = datetime.now(UTC) - timedelta(seconds=1)
            from ai_seller_core.persistence.customer_service import lead_proposal_delivery

            async with factory() as db:
                current_dialog = await db.get(DialogSession, session_id)
                assert (
                    await lead_proposal_delivery(
                        db,
                        dialog=current_dialog,
                        content={"proposal_id": proposal_id, "revision": 3},
                    )
                    is None
                )
            await message(
                "Refresh the expired preview", tool("prepare_lead", changed_preparation), reply()
            )
            async with factory() as db:
                refreshed = await db.get(LeadProposal, proposal_id)
                assert refreshed.revision == 4 and refreshed.action_token_hash != revised_hash
                assert refreshed.expires_at > datetime.now(UTC)
                assert await db.scalar(select(func.count()).select_from(LeadProposal)) == 1
                assert await db.scalar(select(func.count()).select_from(Lead)) == 0
            await message("Actually 60 inches", reply({"screen_size": 60}))
            current = await active_need()
            assert current.parameters == {"category": "TV", "brand": "Samsung", "screen_size": 60}
            assert not [
                f for f in current.facts if f["kind"] == "selection" and not f.get("superseded")
            ]
            async with factory() as db:
                assert (await db.get(LeadProposal, proposal_id)).status == "expired"
            await message(
                "A separate consultation request",
                reply({"category": "consultation"}, {"new_need": True, "need": "Consultation"}),
            )
            service_need = await active_need()
            assert service_need.id != first_need.id and service_need.parameters == {
                "category": "consultation"
            }
            async with factory() as db, db.begin():
                unavailable_catalog = await db.get(CatalogSource, sources[project_id])
                unavailable_catalog.is_authoritative = False
            await message(
                "Book the consultation request",
                tool("prepare_lead", {"need": "Consultation", "items": []}),
                reply(),
            )
            async with factory() as db:
                service = await db.scalar(
                    select(LeadProposal).where(LeadProposal.need_id == service_need.id)
                )
                assert service is not None and service.items == [] and service.status == "pending"
                assert await db.scalar(select(func.count()).select_from(CustomerNeed)) == 2
                assert await db.scalar(select(func.count()).select_from(Lead)) == 0
            async with factory() as db, db.begin():
                available_catalog = await db.get(CatalogSource, sources[project_id])
                available_catalog.is_authoritative = True
            await message(
                "I choose Foreign only product",
                tool(
                    "prepare_lead",
                    {
                        "need": "Foreign only product",
                        "items": [{"product_id": foreign_product, "quantity": "1"}],
                    },
                ),
                reply(),
            )
            async with factory() as db:
                unchanged_service = await db.get(LeadProposal, service.id)
                assert unchanged_service.items == [] and unchanged_service.revision == 1
            await message(
                "Try protected fields",
                tool("prepare_lead", {**preparation, "customer_confirmed": True}),
            )
            await message("Finish information branch", reply(complete=True))
            async with factory() as db:
                assert await db.scalar(select(func.count()).select_from(Lead)) == 0
                assert await db.scalar(select(func.count()).select_from(LeadProposal)) == 2

            # A staged tool result cannot survive closing the actual dialog before commit.
            from ai_seller_core.persistence.customer_service import (
                buyer_business_variables,
                load_buyer_business_run,
            )
            from ai_seller_core.persistence.session_lease import SessionLease

            provider.pause_final = True
            provider.started.clear()
            provider.finish.clear()
            stale_task = asyncio.create_task(
                message(
                    "Revise the preview",
                    tool("prepare_lead", {"need": "Consultation follow-up", "items": []}),
                    reply(),
                )
            )
            await asyncio.wait_for(provider.started.wait(), timeout=60)
            async with factory() as db, db.begin():
                current_dialog = await db.get(DialogSession, session_id)
                lease = SessionLease(
                    session_id=session_id,
                    project_id=project_id,
                    owner=current_dialog.lease_owner,
                    fence=current_dialog.lease_fence,
                    lease_until=current_dialog.lease_until,
                )
                await close_session(db, lease=lease, reason="manual", closed_by=owner.id)
            provider.finish.set()
            await stale_task
            async with factory() as db, db.begin():
                assert (await db.get(LeadProposal, service.id)).revision == 1
                reopened = await open_or_resume_session(
                    db,
                    project_id=project_id,
                    channel_id="max:business",
                    customer_id="max:101",
                    external_chat_id="max:chat:101",
                    worker_id="reopen-business",
                    lease_seconds=120,
                )
                assert reopened is not None and reopened.session_id == session_id
                fresh = await load_buyer_business_run(
                    db, context=reopened, inbox_id=new_id(), text="new inquiry"
                )
                assert fresh.safe_context["parameters"] == {}
                assert buyer_business_variables(fresh, reopened.variables, snapshot) == {}
                await release_session_lease(db, lease=reopened.lease)

            # Real administrative card API reads the facts, not an on-read model summary.
            async def db_override():
                async with factory() as db:
                    yield db

            app = FastAPI()
            app.include_router(router)
            register_exception_handlers(app)
            app.dependency_overrides[get_session] = db_override
            owner_token = create_access_token(
                subject=owner.id,
                account_id=accounts[0].id,
                scopes=scopes_for_role(AccountRole.OWNER),
            )
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                response = await client.get(
                    f"/api/v1/projects/{project_id}/customers/{customer_id}",
                    headers={"Authorization": f"Bearer {owner_token}"},
                )
                assert response.status_code == 200, response.text
                card = response.json()
                assert (
                    len(card["summary"]["needs"]) == 2
                    and len(card["summary"]["shown_options"]) == 5
                )
                assert {fact["text"] for fact in card["summary"]["additional_questions"]} == {
                    "HDMI",
                    "Opening hours",
                    "Office address",
                }
                assert len(card["prepared_results"]) == 2 and card["lead_count"] == 0
                assert card["summary"]["confirmed_results"] == []
                for need in card["summary"]["needs"]:
                    for fact in need["facts"]:
                        for ref in fact["source_messages"]:
                            async with factory() as db:
                                assert await db.get(ChatMessage, ref["message_id"]) is not None
            # Roll back after writing every row, then resume the same durable Inbox job.
            persisted = inbox_handler.persist_buyer_business_run

            async def fail_after_persist(db, *, run, turn):
                await persisted(db, run=run, turn=turn)
                raise RuntimeError("business rollback probe")

            async with factory() as db, db.begin():
                rollback_event = await ingest_channel_event(
                    db,
                    project_id=project_id,
                    channel_id="max:business",
                    provider_event_id="rollback-business",
                    event_type="message",
                    normalized_event={
                        "customer_id": "max:101",
                        "external_chat_id": "max:chat:101",
                        "external_message_id": "rollback-business",
                        "text": "New consultation",
                    },
                    correlation_id=uuid4().hex,
                )
            provider.turns.extend(
                [tool("prepare_lead", {"need": "New consultation", "items": []}), reply()]
            )
            monkeypatch.setattr(inbox_handler, "persist_buyer_business_run", fail_after_persist)
            with pytest.raises(RuntimeError, match="business rollback probe"):
                await handlers["process_inbound_event"](
                    {"project_id": project_id, "inbox_event_id": rollback_event.event_id}
                )
            monkeypatch.setattr(inbox_handler, "persist_buyer_business_run", persisted)
            async with factory() as db:
                assert await db.scalar(select(func.count()).select_from(CustomerNeed)) == 2
                assert await db.scalar(select(func.count()).select_from(LeadProposal)) == 2
            provider.turns.extend(
                [tool("prepare_lead", {"need": "New consultation", "items": []}), reply()]
            )
            await drain("inbound_dialog")
            await drain("outbound_delivery")
            async with factory() as db:
                assert await db.scalar(select(func.count()).select_from(CustomerNeed)) == 3
                assert await db.scalar(select(func.count()).select_from(LeadProposal)) == 3
                assert await db.scalar(select(func.count()).select_from(Lead)) == 0

            # A real website form and buyer JWT expose only their own prepared preview.
            async with factory() as db, db.begin():
                project = await db.get(Project, project_id)
                website = Channel(
                    project_id=project_id, channel_id="website:business", provider="website"
                )
                db.add(website)
                await db.flush()
                issued = await issue_collection_context(
                    db,
                    project=project,
                    channel=website,
                    external_user_id="browser-business",
                    external_chat_id="browser-business-chat",
                )
                buyer = BuyerContext.model_validate(issued["context"])
                await submit_customer_collection(
                    db,
                    context=buyer,
                    expected_revision=1,
                    idempotency_key="website-business-form",
                    values={
                        "name": "WebsiteFormOnlyName",
                        "phone": "+79995550987",
                        "email": "website-form@example.org",
                    },
                    consent_version="business-v1",
                    accepted=True,
                )
                assert buyer.customer_id != customer_id
            website_transport = "website:" + buyer.identity_id
            await message(
                "Need Samsung television 55 inches",
                reply(
                    {"category": "TV", "brand": "Samsung", "screen_size": 55},
                    {"need": "Television"},
                ),
                channel_id="website:business",
                customer_transport=website_transport,
                external_chat_id=buyer.external_chat_id,
            )
            async with factory() as db:
                one_message_need = await db.scalar(
                    select(CustomerNeed).where(CustomerNeed.customer_id == buyer.customer_id)
                )
                assert one_message_need.parameters == {
                    "category": "TV",
                    "brand": "Samsung",
                    "screen_size": 55,
                }
                sources = {
                    fact["source_messages"][0]["message_id"]
                    for fact in one_message_need.facts
                    if fact["kind"].startswith("parameter:")
                }
                assert len(sources) == 1
            await message(
                "Also a consultation request",
                tool("prepare_lead", {"need": "Consultation", "items": []}),
                reply({"category": "consultation"}, {"new_need": True, "need": "Consultation"}),
                channel_id="website:business",
                customer_transport=website_transport,
                external_chat_id=buyer.external_chat_id,
            )
            async with factory() as db:
                website_proposal = await db.scalar(
                    select(LeadProposal).where(LeadProposal.customer_id == buyer.customer_id)
                )
                assert website_proposal is not None
            buyer_token = create_buyer_token(
                buyer, expires_at=datetime.now(UTC) + timedelta(minutes=5)
            )
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app), base_url="http://test"
            ) as client:
                view = await client.get(
                    f"/api/v1/chat/lead-proposals/{website_proposal.id}",
                    headers={"Authorization": f"Bearer {buyer_token}"},
                )
                assert view.status_code == 200, view.text
                assert len(view.json()["actions"]) == 2 and view.json()["status"] == "pending"
                assert "question" in view.json() and view.headers["cache-control"] == "no-store"
                foreign_view = await client.get(
                    f"/api/v1/chat/lead-proposals/{proposal_id}",
                    headers={"Authorization": f"Bearer {buyer_token}"},
                )
                assert foreign_view.status_code == 404, foreign_view.text
                cannot_list = await client.get(
                    f"/api/v1/projects/{project_id}/customers",
                    headers={"Authorization": f"Bearer {buyer_token}"},
                )
                assert cannot_list.status_code == 401
            captured_sites = json.dumps(provider.requests + provider.count_requests, default=str)
            assert "WebsiteFormOnlyName" not in captured_sites
            assert "website-form@example.org" not in captured_sites
            for payload in sender.payloads:
                for action in payload.get("actions", []):
                    assert action["payload"] not in captured_sites
                    assert action["payload"].split(":", 1)[1] not in captured_sites

            captured = json.dumps(provider.requests + provider.count_requests, default=str)
            for private in (
                "FormOnlyBuyer2026",
                "+79995550987",
                "form-only@example.test",
                "FormOnlyMedicalSentinel",
                token_value,
            ):
                assert private not in captured
            with pytest.raises(DBAPIError):
                await migrate("20270119_customer_capacity", downgrade=True)
            # Explicit erasure also knows the new dependent tables and permanent packages.
            from ai_seller_core.persistence.customer_service import customer_capacity_revision

            async with factory() as db, db.begin():
                db.add(DancoinBalance(account_id=accounts[0].id, grant_balance=Decimal("100")))
                await db.flush()
                project = await db.get(Project, project_id)
                await purchase_customer_capacity(
                    db,
                    account_id=accounts[0].id,
                    project_id=project_id,
                    actor_id=owner.id,
                    expected_revision=customer_capacity_revision(project),
                    idempotency_key="erasure-capacity-package",
                    request_data={},
                )
            async with factory() as db, db.begin():
                await _delete_project_rows(db, project_id)
            async with factory() as db:
                assert await db.scalar(select(func.count()).select_from(CustomerNeed)) == 0
                assert await db.scalar(select(func.count()).select_from(LeadProposal)) == 0
        finally:
            if created:
                async with engine.begin() as connection:
                    await connection.exec_driver_sql(f'DROP SCHEMA "{schema}" CASCADE')
            await engine.dispose()

    try:
        asyncio.run(verify())
    finally:
        get_settings.cache_clear()


@pytest.mark.parametrize(
    "quantity", [True, False, None, "0", "-1", "NaN", "Infinity", "1.0001", "1000000000"]
)
def test_prepare_lead_rejects_invalid_quantity(quantity):
    from pydantic import ValidationError

    from ai_seller_core.dialog.catalog_tools import PrepareLeadArguments

    with pytest.raises(ValidationError):
        PrepareLeadArguments.model_validate(
            {
                "need": "Consultation",
                "items": [
                    {"product_id": "00000000-0000-4000-8000-000000000001", "quantity": quantity}
                ],
            }
        )


def test_prepare_lead_cannot_supply_protected_state():
    from pydantic import ValidationError

    from ai_seller_core.dialog.catalog_tools import PrepareLeadArguments
    from ai_seller_core.dialog.tool_executor import DEFAULT_TOOL_REGISTRY, BusinessTurnUpdate

    for field in (
        "customer_confirmed",
        "consent_given",
        "project_id",
        "customer_id",
        "session_id",
        "verification_status",
    ):
        with pytest.raises(ValidationError):
            PrepareLeadArguments.model_validate({"need": "Consultation", "items": [], field: True})
        with pytest.raises(ValidationError):
            BusinessTurnUpdate.model_validate({field: True})
    tools = DEFAULT_TOOL_REGISTRY.available_tools(
        project_id="project", allowed_names={"prepare_lead"}
    )
    assert [tool["function"]["name"] for tool in tools] == ["prepare_lead"]
    assert set(tools[0]["function"]["parameters"]["properties"]) == {"need", "items", "new_need"}


def test_business_action_capability_is_not_persisted_as_text():
    from ai_seller_core.persistence.customer_service import protect_lead_action_event

    token = "a" * 32
    event = protect_lead_action_event(
        {"text": "lc:" + token, "lead_action": {"kind": "forged"}}, event_type="callback"
    )
    assert token not in json.dumps(event)
    assert event["lead_action"]["kind"] == "confirm"
    assert event["lead_action"]["token_hash"] != token
    embedded = protect_lead_action_event(
        {"text": "example lc:" + token + " end"}, event_type="message"
    )
    assert token not in json.dumps(embedded)
    assert "lead_action" not in embedded
    assert "lead_action" not in protect_lead_action_event(
        {"text": "hello", "lead_action": {"kind": "confirm"}}, event_type="message"
    )


def test_prepare_lead_requires_actual_buyer_node_scope():
    from ai_seller_core.dialog.catalog_tools import register_lead_preparation_tool
    from ai_seller_core.dialog.runtime import ToolCall
    from ai_seller_core.dialog.tool_executor import (
        BuyerBusinessRun,
        RegisteredToolExecutor,
        ToolExecutionError,
        ToolRegistry,
        buyer_business_run,
        buyer_llm_node,
    )

    class Audit:
        async def persist(self, record):
            pass

    def no_database():
        raise AssertionError("Unauthorized preparation reached the database")

    async def verify():
        registry = ToolRegistry()
        register_lead_preparation_tool(registry, session_factory=no_database)
        executor = RegisteredToolExecutor(registry, audit_sink=Audit())
        call = ToolCall(
            name="prepare_lead", arguments={"need": "Consultation", "items": []}, call_id="call"
        )
        denied = await executor.execute(
            project_id="p", session_id="s", call=call, allowed_names={"prepare_lead"}
        )
        assert denied["outcome"] == "unavailable"
        with pytest.raises(ToolExecutionError):
            await executor.execute(project_id="p", session_id="s", call=call, allowed_names=set())
        run = BuyerBusinessRun(
            project_id="p",
            session_id="s",
            inbox_id="i",
            release_id="r",
            generation=0,
            lease_fence=1,
            lease_owner="worker",
            message="request",
            inbound_message_id="m",
        )
        with (
            buyer_business_run(run),
            buyer_llm_node(
                project_id="p",
                session_id="s",
                scenario_id="scenario",
                node_id="node",
                allowed_names=[],
            ),
        ):
            denied = await executor.execute(
                project_id="p", session_id="s", call=call, allowed_names={"prepare_lead"}
            )
            assert denied["outcome"] == "unavailable"

    asyncio.run(verify())


def test_business_history_projection_excludes_server_quote_actions():
    from ai_seller_core.persistence.customer_service import (
        _business_ai_option,
        _business_explicit_product_choice,
    )
    from ai_seller_core.persistence.safe_json import project_ai_history

    history = [{"role": "user", "content": {"text": "Need a television"}}]
    for source in ("business_options", "lead_confirmation", "lead_preview"):
        history.append(
            {"role": "assistant", "content": {"source": source, "text": "private transport action"}}
        )
        history.append(
            {
                "role": "assistant",
                "content": json.dumps({"source": source, "text": "transport action"}),
            }
        )
    projected = project_ai_history(history)
    assert len(projected) == 1 and projected[0]["role"] == "user"
    assert project_ai_history(
        [{"role": "user", "content": {"source": [], "text": "ordinary message"}}]
    )
    fact = {
        "id": "option",
        "text": "Samsung television",
        "parameters": {
            "product_id": "product",
            "ordinal": 2,
            "commercial_terms": "old price 1000 RUB",
        },
    }
    assert _business_ai_option(fact)["parameters"] == {"product_id": "product", "ordinal": 2}
    assert not _business_explicit_product_choice(
        "Does Samsung television have HDMI?", "Samsung television"
    )
    assert not _business_explicit_product_choice(
        "I choose not Samsung television", "Samsung television"
    )
    assert _business_explicit_product_choice("I choose Samsung television", "Samsung television")


def test_business_new_need_same_turn_keeps_previous_proposal_separate():
    from types import SimpleNamespace

    from ai_seller_core.dialog.tool_executor import BuyerBusinessRun, buyer_business_run
    from ai_seller_core.persistence.customer_service import record_buyer_business_output

    run = BuyerBusinessRun(
        project_id="p",
        session_id="s",
        inbox_id="next-inbox",
        release_id="r",
        generation=0,
        lease_fence=1,
        lease_owner="worker",
        message="New consultation",
        inbound_message_id="m",
        need_id="old-need",
        safe_context={
            "description": "Television",
            "parameters": {"category": "TV"},
            "selection": [{"id": "old-option"}],
        },
    )
    run.proposal = {
        "id": "old-proposal",
        "items": [],
        "base_hash": "old-hash",
        "base_revision": 2,
        "base_valid": True,
        "unchanged": True,
    }
    node = SimpleNamespace(
        extraction_schema=[SimpleNamespace(key="category", description="Category")]
    )
    with buyer_business_run(run):
        record_buyer_business_output(
            node=node,
            scenario_id="scenario",
            extracted_values={"category": "consultation"},
            business_update={"new_need": True, "need": "Consultation"},
        )
    assert run.need_id != "old-need" and run.proposal["id"] != "old-proposal"
    assert run.proposal["need_id"] == run.need_id
    assert run.proposal["base_revision"] == 0 and not run.proposal["base_valid"]
    assert run.safe_context["parameters"] == {"category": "consultation"}
    assert run.safe_context["selection"] == []
    with buyer_business_run(run):
        record_buyer_business_output(
            node=node,
            scenario_id="scenario",
            extracted_values={},
            business_update={"need": "Office hours", "question_topics": ["Office hours"]},
        )
    assert run.safe_context["description"] == "Consultation"
    assert run.operations[-1]["kind"] == "question"


def test_server_business_price_survives_without_trusting_user_or_model_text():
    from ai_seller_core.dialog.session_service import MessageInput, _redact_outbound_content
    from ai_seller_core.dialog.tool_executor import BuyerBusinessRun
    from ai_seller_core.persistence.customer_service import build_buyer_business_messages

    phone = "+79991234567"
    run = BuyerBusinessRun(
        project_id="p",
        session_id="s",
        inbox_id="i",
        release_id="r",
        generation=0,
        lease_fence=1,
        lease_owner="worker",
        message="request",
        inbound_message_id="m",
        safe_context={"parameters": {"note": phone}},
    )
    run.proposal = {
        "id": "proposal",
        "need": f"Device request {phone}",
        "contact_revision": 1,
        "items": [
            {
                "quantity": "1",
                "product_snapshot": {
                    "name": "Device",
                    "price": "1001.0000",
                    "currency": "RUB",
                    "stock": "2",
                },
            }
        ],
    }
    rendered = build_buyer_business_messages(run)[0]
    assert phone not in rendered["text"] and "1001.0000" in rendered["text"]
    trusted = MessageInput(
        role="assistant",
        content={
            "source": "lead_confirmation",
            "text": rendered["text"],
            "metadata": {"phone": phone},
        },
        trusted_business_text=True,
    )
    stored = _redact_outbound_content(trusted)
    assert "1001.0000" in stored["text"] and phone not in str(stored)
    for role, flag in (("assistant", False), ("user", True)):
        forged = MessageInput(
            role=role,
            trusted_business_text=flag,
            content={"source": "lead_confirmation", "text": phone},
        )
        assert phone not in str(_redact_outbound_content(forged))


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("Да", "confirm"),
        ("  дА\n", "confirm"),
        ("\tНЕТ ", "reject"),
        ("Да, но цена высокая", None),
        ("Нет, лучше другой", None),
        ("Не знаю", None),
        ("Да!", None),
        ("Сколько HDMI?", None),
        ("yes", None),
        ("", None),
        (None, None),
        (True, None),
    ],
)
def test_lead_confirmation_only_whole_buyer_commands(text, expected):
    from ai_seller_core.persistence.customer_service import normalize_lead_answer

    assert normalize_lead_answer(text) == expected


def test_lead_confirmation_state_and_projection_isolate_private_snapshot():
    from types import SimpleNamespace

    from ai_seller_core.persistence.customer_service import (
        _lead_confirmation_projection,
        lead_confirmation_state,
    )
    from ai_seller_core.persistence.safe_json import (
        contains_protected_customer_data,
        project_ai_data,
        project_ai_history,
    )

    row = SimpleNamespace(
        status="pending",
        expires_at=datetime.now(UTC) + timedelta(minutes=5),
        question_suspended_at=None,
        question_presented_at=None,
    )
    assert lead_confirmation_state(row) == "awaiting_presentation"
    row.question_presented_at = datetime.now(UTC)
    assert lead_confirmation_state(row) == "active"
    row.question_suspended_at = datetime.now(UTC)
    assert lead_confirmation_state(row) == "suspended"
    row.status = "confirmed"
    assert lead_confirmation_state(row) == "consumed"
    assert project_ai_data({"buyer_snapshot": {"unknown_medical_field": "PrivateValue"}}) == {}
    assert contains_protected_customer_data({"local_confirmation": {"lead_id": "forged"}})
    for source in ("lead_confirmation_answer", "lead_confirmation_result"):
        assert not project_ai_history(
            [{"role": "user", "content": {"source": source, "text": "Да"}}]
        )
    legacy = SimpleNamespace(
        proposal_id=None,
        customer_confirmed=True,
        request_data={"confirmation": {"method": "button"}},
    )
    assert _lead_confirmation_projection(legacy) is None


def test_buyer_lead_action_body_cannot_change_commercial_or_customer_data():
    from pydantic import ValidationError

    from ai_seller_core.api.v1.schemas import BuyerLeadActionCommand

    payload = "lc:" + "A" * 32
    assert BuyerLeadActionCommand(payload=payload).payload == payload
    for extra in ("customer_id", "price", "items", "customer_confirmed", "awaiting_confirmation"):
        with pytest.raises(ValidationError):
            BuyerLeadActionCommand.model_validate({"payload": payload, extra: True})


def test_customer_business_preparation_postgresql(monkeypatch):
    _customer_business_postgresql(monkeypatch)


def test_customer_confirmation_postgresql(monkeypatch):
    _customer_business_postgresql(monkeypatch, confirmation_checks=True)


async def _verify_lead_confirmation_protocol(
    *,
    factory,
    engine,
    message,
    reply,
    tool,
    drain,
    provider,
    sender,
    handlers,
    project_id,
    customer_id,
    session_id,
    product_ids,
    owner,
    account_id,
):
    from ai_seller_core.persistence import customer_service
    from ai_seller_core.persistence.access_policy import scopes_for_role
    from ai_seller_core.persistence.application_models import LeadProposal
    from ai_seller_core.persistence.catalog_models import Product

    async def latest(sid=session_id):
        async with factory() as db:
            return await db.scalar(
                select(LeadProposal)
                .where(LeadProposal.session_id == sid)
                .order_by(LeadProposal.created_at.desc(), LeadProposal.id.desc())
                .limit(1)
            )

    async def count_leads():
        async with factory() as db:
            return await db.scalar(select(func.count()).select_from(Lead))

    async def prepare(need, *, items=None, text_value=None, new=True, deliver=True, **channel):
        await message(
            text_value or f"Need {need}",
            tool("prepare_lead", {"need": need, "items": items or [], "new_need": new}),
            reply(business={"new_need": new, "need": need}),
            deliver=deliver,
            **channel,
        )
        return await latest(channel.pop("sid", session_id) if "sid" in channel else session_id)

    # A received Yes cannot bind to a question that has not been presented.
    pending = await prepare("First consultation", deliver=False)
    assert pending.question_presented_at is None
    calls = len(provider.requests)
    await message(" Да ", deliver=False)
    assert await count_leads() == 0 and len(provider.requests) == calls
    await drain("outbound_delivery")
    pending = await latest()
    assert pending.question_presented_at is not None
    await engine.dispose()  # No in-memory wait: fresh pool/worker consumes the persisted ask.
    await message("  дА\n")
    assert len(provider.requests) == calls and await count_leads() == 1
    async with factory() as db:
        first = await db.scalar(select(Lead).where(Lead.proposal_id == pending.id))
        frozen = deepcopy(first.request_data)
        first_id = first.id
        assert first.customer_confirmed and first.consent_given
        assert first.request_data["confirmation"]["method"] == "text"
        answer_id = first.request_data["confirmation"]["answer_message_id"]
        assert (await db.get(ChatMessage, answer_id)).content[
            "source"
        ] == "lead_confirmation_answer"
        identity = await db.scalar(
            select(CustomerIdentity).where(CustomerIdentity.customer_id == customer_id)
        )
        assert identity.verification_status == "unverified"
    # New transport ID and the button both replay the same business action.
    await message("Да", event_id="same-decision-new-id")
    await message(
        customer_service.lead_proposal_actions(pending)[0]["payload"], event_type="callback"
    )
    assert await count_leads() == 1 and len(provider.requests) == calls
    await message(
        "Please repeat confirmed request",
        tool("prepare_lead", {"need": "First consultation", "items": []}),
        reply(),
    )
    assert await count_leads() == 1
    assert (await latest()).status == "confirmed"
    assert first_id in json.dumps(provider.requests[-1])
    async with factory() as db, db.begin():
        current = await db.get(Customer, customer_id)
        current.profile = {**current.profile, "name": "ChangedFormOnlyName"}
        current.revision += 1
    async with factory() as db:
        assert (await db.get(Lead, first_id)).request_data == frozen
    with pytest.raises(DBAPIError):
        async with factory() as db, db.begin():
            row = await db.get(Lead, first_id)
            row.request_data = {"confirmation": {"method": "forged"}}
            await db.flush()
    with pytest.raises(DBAPIError):
        async with factory() as db, db.begin():
            row = await db.get(LeadProposal, pending.id)
            row.need = "forged"
            await db.flush()

    # Reject is a separate trusted decision and leaves the conversation open.
    pending = await prepare("Declined consultation")
    await message("  НЕТ ")
    assert (await latest()).status == "cancelled" and await count_leads() == 1
    async with factory() as db:
        assert (await db.get(DialogSession, session_id)).state == "active"

    # Every non-binary message suspends the ask. A Yes about delivery goes to AI.
    pending = await prepare("Consultation with questions")
    old_action = customer_service.lead_proposal_actions(pending)[0]["payload"]
    await message("Сколько HDMI?", reply(business={"question_topics": ["HDMI"]}))
    assert (await latest()).question_suspended_at is not None
    calls = len(provider.requests)
    await message("Да", reply())
    assert len(provider.requests) == calls + 1 and await count_leads() == 1
    calls = len(provider.requests)
    await message(old_action, event_type="callback")
    assert len(provider.requests) == calls and await count_leads() == 1
    pending = await prepare("Consultation with questions", new=False)
    assert pending.revision > 1 and pending.question_suspended_at is None
    question = pending.presentation_message_id
    async with factory() as db:
        question_created = (await db.get(ChatMessage, question)).created_at
    calls = len(provider.requests)
    await message("Да", received_at_override=question_created - timedelta(microseconds=1))
    assert len(provider.requests) == calls and await count_leads() == 1
    # Reply-to another question is not a confirmation even with exact Yes.
    await message("Да", reply(), metadata={"reply_to_message_id": "another-question"})
    assert await count_leads() == 1 and (await latest()).question_suspended_at is not None
    pending = await prepare("Consultation with questions", new=False)
    calls = len(provider.requests)
    await message("Да, но цена высокая", reply())
    assert len(provider.requests) == calls + 1 and await count_leads() == 1
    pending = await prepare("Consultation with questions", new=False)
    calls = len(provider.requests)
    await message("Да", reply(), metadata={"is_forwarded": True})
    assert len(provider.requests) == calls + 1 and await count_leads() == 1
    pending = await prepare("Consultation with questions", new=False)
    await message(
        customer_service.lead_proposal_actions(pending)[0]["payload"], event_type="callback"
    )
    assert await count_leads() == 2

    # A price change rotates the version/question; the old Yes creates nothing.
    pending = await prepare(
        "Selected television",
        items=[{"product_id": product_ids[1], "quantity": "1"}],
        text_value="I choose Samsung television 1",
    )
    old_revision, old_hash = pending.revision, pending.action_token_hash
    async with factory() as db, db.begin():
        product = await db.get(Product, product_ids[1])
        product.price = Decimal("2001")
    calls = len(provider.requests)
    await message("Да")
    refreshed = await latest()
    assert len(provider.requests) == calls and await count_leads() == 2
    assert refreshed.id == pending.id and refreshed.revision == old_revision + 1
    assert refreshed.action_token_hash != old_hash and "2001" in refreshed.presentation_text
    await message("Да")
    async with factory() as db:
        priced = await db.scalar(select(Lead).where(Lead.proposal_id == refreshed.id))
        assert (
            priced is not None
            and priced.request_data["confirmation"]["revision"] == refreshed.revision
        )
        saved_item = await db.scalar(select(LeadItem).where(LeadItem.lead_id == priced.id))
        assert Decimal(saved_item.product_snapshot["price"]) == Decimal("2001")
        assert (await db.get(Product, product_ids[1])).stock == Decimal("2")

    pending = await prepare("Missing consent")
    async with factory() as db, db.begin():
        customer = await db.get(Customer, customer_id)
        customer.consent_status = "pending"
    calls = len(provider.requests)
    await message(
        customer_service.lead_proposal_actions(pending)[0]["payload"], event_type="callback"
    )
    assert await count_leads() == 3 and len(provider.requests) == calls
    assert (await latest()).status == "expired"
    async with factory() as db, db.begin():
        (await db.get(Customer, customer_id)).consent_status = "accepted"
    pending = await prepare("Expired consultation")
    async with factory() as db, db.begin():
        (await db.get(LeadProposal, pending.id)).expires_at = datetime.now(UTC) - timedelta(
            seconds=1
        )
    await message(
        customer_service.lead_proposal_actions(pending)[0]["payload"], event_type="callback"
    )
    assert await count_leads() == 3

    # Failure after all writes rolls the entire first transaction back; the
    # original durable job subsequently creates exactly one Lead.
    pending = await prepare("Rollback consultation")
    real_commit = customer_service._commit_lead_exchange

    async def crash_after_commit_rows(*args, **kwargs):
        await real_commit(*args, **kwargs)
        raise RuntimeError("lead rollback probe")

    from unittest.mock import patch

    with patch.object(customer_service, "_commit_lead_exchange", new=crash_after_commit_rows):
        with pytest.raises(AssertionError):
            await message("Да", event_id="lead-rollback", deliver=False)
    assert await count_leads() == 3 and (await latest()).status == "pending"
    async with factory() as db, db.begin():
        retry = await db.scalar(
            select(BackgroundJob).where(
                BackgroundJob.kind == "process_inbound_event", BackgroundJob.status == "retrying"
            )
        )
        retry.available_at = datetime.now(UTC) - timedelta(seconds=1)
    await drain("inbound_dialog")
    await drain("outbound_delivery")
    assert await count_leads() == 4

    # The channel's failed ACK is after the local commit, never a Lead rollback.
    pending = await prepare("ACK retry consultation")
    await message("Да", deliver=False)
    assert await count_leads() == 5
    sender.fail_next = True
    with pytest.raises(AssertionError):
        await drain("outbound_delivery")
    assert await count_leads() == 5
    await message(
        customer_service.lead_proposal_actions(pending)[0]["payload"],
        event_type="callback",
        deliver=False,
    )
    async with factory() as db, db.begin():
        retries = (
            await db.scalars(
                select(BackgroundJob).where(
                    BackgroundJob.queue == "outbound_delivery", BackgroundJob.status == "retrying"
                )
            )
        ).all()
        for row in retries:
            row.available_at = datetime.now(UTC) - timedelta(seconds=1)
    await drain("outbound_delivery")
    assert await count_leads() == 5

    # Two authenticated Inbox inputs race for the same prepared proposal.
    pending = await prepare("Concurrent consultation")
    async with factory() as db, db.begin():
        events = []
        for body, event_type in (
            ("Да", "message"),
            (customer_service.lead_proposal_actions(pending)[0]["payload"], "callback"),
        ):
            events.append(
                await ingest_channel_event(
                    db,
                    project_id=project_id,
                    channel_id="max:business",
                    provider_event_id=uuid4().hex,
                    event_type=event_type,
                    normalized_event={
                        "customer_id": "max:101",
                        "external_chat_id": "max:chat:101",
                        "external_message_id": uuid4().hex,
                        "text": body,
                    },
                    correlation_id=uuid4().hex,
                )
            )
    workers = [
        Worker(
            queue="inbound_dialog",
            handlers=handlers,
            settings=Settings(),
            worker_id=f"confirm-race-{index}",
            session_factory=factory,
        )
        for index in range(2)
    ]
    jobs = [await _claim_ready_job(worker) for worker in workers]
    await asyncio.gather(*(worker._execute(job) for worker, job in zip(workers, jobs, strict=True)))
    async with factory() as db, db.begin():
        retries = (
            await db.scalars(
                select(BackgroundJob).where(
                    BackgroundJob.queue == "inbound_dialog", BackgroundJob.status == "retrying"
                )
            )
        ).all()
        for row in retries:
            row.available_at = datetime.now(UTC) - timedelta(seconds=1)
    await drain("inbound_dialog")
    await drain("outbound_delivery")
    assert await count_leads() == 6
    async with factory() as db:
        ids = [
            (await db.get(InboxEvent, item.event_id)).normalized_event["lead_receipt"]["lead_id"]
            for item in events
        ]
        assert len(set(ids)) == 1

    # Stale/foreign identities cannot consume the nonce or create a card.
    pending = await prepare("Identity consultation")
    async with factory() as db, db.begin():
        other_customer = await resolve_customer_identity(
            db, project_id=project_id, channel_type="max", external_user_id="202"
        )
        source_dialog = await db.get(DialogSession, session_id)
        db.add(
            DialogSession(
                id=new_id(),
                project_id=project_id,
                channel_id="max:business",
                customer_id="max:202",
                customer_record_id=other_customer.id,
                external_chat_id="max:chat:202",
                release_id=source_dialog.release_id,
                state="active",
            )
        )
    calls = len(provider.requests)
    await message(
        customer_service.lead_proposal_actions(pending)[0]["payload"],
        event_type="callback",
        customer_transport="max:202",
        external_chat_id="max:chat:202",
    )
    assert await count_leads() == 6 and len(provider.requests) == calls
    async with factory() as db, db.begin():
        context = await open_or_resume_session(
            db,
            project_id=project_id,
            channel_id="max:business",
            customer_id="max:101",
            external_chat_id="max:chat:101",
            worker_id="close-confirmation",
            lease_seconds=60,
        )
        await close_session(db, lease=context.lease, reason="manual", closed_by=owner.id)
    await message(
        customer_service.lead_proposal_actions(pending)[0]["payload"], event_type="callback"
    )
    async with factory() as db, db.begin():
        assert (await db.get(DialogSession, session_id)).state == "closed"
        reopened = await open_or_resume_session(
            db,
            project_id=project_id,
            channel_id="max:business",
            customer_id="max:101",
            external_chat_id="max:chat:101",
            worker_id="reopen-confirmation",
            lease_seconds=60,
        )
        await release_session_lease(db, lease=reopened.lease)
    await message(
        customer_service.lead_proposal_actions(pending)[0]["payload"], event_type="callback"
    )
    assert await count_leads() == 6 and len(provider.requests) == calls

    async def db_override():
        async with factory() as db:
            yield db

    app = FastAPI()
    app.include_router(router)
    register_exception_handlers(app)
    app.dependency_overrides[get_session] = db_override
    owner_token = create_access_token(
        subject=owner.id, account_id=account_id, scopes=scopes_for_role(AccountRole.OWNER)
    )
    # A real website form, typed preview and explicit widget presentation receipt.
    async with factory() as db, db.begin():
        project = await db.get(Project, project_id)
        website = Channel(project_id=project_id, channel_id="website:business", provider="website")
        db.add(website)
        await db.flush()
        issued = await issue_collection_context(
            db,
            project=project,
            channel=website,
            external_user_id="confirmation-browser",
            external_chat_id="confirmation-browser-chat",
        )
        buyer = BuyerContext.model_validate(issued["context"])
        await submit_customer_collection(
            db,
            context=buyer,
            expected_revision=1,
            idempotency_key="confirmation-site-form",
            values={
                "name": "WebsiteConfirmationPrivate",
                "phone": "+79995550987",
                "email": "confirmation-private@example.org",
            },
            consent_version="business-v1",
            accepted=True,
        )
    site = {
        "channel_id": "website:business",
        "customer_transport": "website:" + buyer.identity_id,
        "external_chat_id": buyer.external_chat_id,
    }
    await message(
        "Need website consultation",
        tool("prepare_lead", {"need": "Website consultation", "items": [], "new_need": True}),
        reply(business={"new_need": True, "need": "Website consultation"}),
        deliver=False,
        **site,
    )
    site_proposal = await latest(buyer.session_id)
    buyer_token = create_buyer_token(buyer, expires_at=datetime.now(UTC) + timedelta(minutes=10))
    auth = {"Authorization": f"Bearer {buyer_token}"}
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        route = f"/api/v1/chat/lead-proposals/{site_proposal.id}"
        view = await client.get(route, headers=auth)
        assert view.status_code == 200, view.text
        assert view.json()["confirmation_state"] == "awaiting_presentation"
        payload = view.json()["actions"][0]["payload"]
        # Own binding is enforced before command headers and no customer/price body.
        foreign = await client.post(
            f"/api/v1/chat/lead-proposals/{pending.id}/actions",
            headers=auth,
            json={"payload": payload},
        )
        assert foreign.status_code == 404
        missing = await client.post(route + "/actions", headers=auth, json={"payload": payload})
        assert missing.status_code == 428
        malformed = await client.post(
            route + "/actions",
            headers={**auth, "If-Match": '"1"', "Idempotency-Key": "forged"},
            json={"payload": payload, "customer_confirmed": True, "price": "1"},
        )
        assert malformed.status_code == 422
        shown = await client.post(
            route + "/presentations",
            headers={**auth, "If-Match": '"1"', "Idempotency-Key": "shown"},
            json={"payload": payload},
        )
        assert shown.status_code == 200, shown.text
        assert await count_leads() == 6
        calls = len(provider.requests)
        responses = await asyncio.gather(
            *(
                client.post(
                    route + "/actions",
                    headers={**auth, "If-Match": '"1"', "Idempotency-Key": key},
                    json={"payload": payload},
                )
                for key in ("parallel-button-1", "parallel-button-2")
            )
        )
        assert [response.status_code for response in responses] == [200, 200], [
            response.text for response in responses
        ]
        ids = {response.json()["lead_id"] for response in responses}
        assert len(ids) == 1 and await count_leads() == 7
        assert len(provider.requests) == calls
        site_lead_id = ids.pop()
        retry = await client.post(
            route + "/actions",
            headers={**auth, "If-Match": '"1"', "Idempotency-Key": "parallel-button-1"},
            json={"payload": payload},
        )
        assert retry.status_code == 200 and retry.json()["lead_id"] == site_lead_id
        conflict = await client.post(
            route + "/actions",
            headers={**auth, "If-Match": '"1"', "Idempotency-Key": "parallel-button-1"},
            json={"payload": "lr:" + payload.split(":", 1)[1]},
        )
        assert conflict.status_code == 409
        stale = await client.post(
            route + "/actions",
            headers={**auth, "If-Match": '"999"', "Idempotency-Key": "stale-version"},
            json={"payload": payload},
        )
        assert stale.status_code == 409
        saved = await client.get(
            f"/api/v1/projects/{project_id}/leads/{site_lead_id}",
            headers={"Authorization": f"Bearer {owner_token}"},
        )
        assert saved.status_code == 200, saved.text
        assert saved.json()["confirmation_source"] == "button"
        assert (
            saved.json()["confirmation_proof"]["question_message_id"]
            == site_proposal.presentation_message_id
        )
        assert "buyer_snapshot" not in saved.json()
        card = await client.get(
            f"/api/v1/projects/{project_id}/customers/{buyer.customer_id}",
            headers={"Authorization": f"Bearer {owner_token}"},
        )
        assert card.status_code == 200, card.text
        assert len(card.json()["summary"]["confirmed_results"]) == 1
        assert card.json()["prepared_results"][0]["lead_id"] == site_lead_id
    await drain("inbound_dialog")  # Inline HTTP commands' queued jobs are terminal no-ops.
    await drain("outbound_delivery")
    assert await count_leads() == 7

    # Website text takes the same path after the widget's version-bound receipt.
    await message(
        "Need another website consultation",
        tool(
            "prepare_lead", {"need": "Another website consultation", "items": [], "new_need": True}
        ),
        reply(business={"new_need": True, "need": "Another website consultation"}),
        deliver=False,
        **site,
    )
    another = await latest(buyer.session_id)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:
        shown = await client.post(
            f"/api/v1/chat/lead-proposals/{another.id}/presentations",
            headers={**auth, "If-Match": '"1"', "Idempotency-Key": "shown-another"},
            json={"payload": customer_service.lead_proposal_actions(another)[0]["payload"]},
        )
        assert shown.status_code == 200, shown.text
    calls = len(provider.requests)
    await message("Да", **site)
    assert await count_leads() == 8 and len(provider.requests) == calls
    async with factory() as db:
        text_site = await db.scalar(select(Lead).where(Lead.proposal_id == another.id))
        assert text_site.request_data["confirmation"]["method"] == "text"
        assert text_site.request_data["confirmation"]["presentation_transport"] == "buyer_widget"
        assert await db.scalar(select(func.count()).select_from(LeadItem)) == 1
    captured = json.dumps(provider.requests + provider.count_requests, default=str)
    for private in (
        "FormOnlyBuyer2026",
        "ChangedFormOnlyName",
        "FormOnlyMedicalSentinel",
        "+79995550987",
        "WebsiteConfirmationPrivate",
        "confirmation-private@example.org",
    ):
        assert private not in captured
    for outgoing in sender.payloads:
        for action in outgoing.get("actions", []):
            assert action["payload"] not in captured
            assert action["payload"].split(":", 1)[1] not in captured
    with pytest.raises(DBAPIError):
        async with engine.begin() as connection:

            def downgrade(sync):
                config = Config()
                config.set_main_option("script_location", str(ROOT / "migrations"))
                config.attributes["connection"] = sync
                command.downgrade(config, "20270120_lead_preparation")

            await connection.run_sync(downgrade)


def test_customer_lead_management_postgresql(monkeypatch) -> None:
    _customer_business_postgresql(monkeypatch, confirmation_checks=True, lead_api_checks=True)


@pytest.mark.parametrize(
    "protected",
    [
        "customer_confirmed",
        "consent_given",
        "request_data",
        "project_id",
        "customer_id",
        "session_id",
        "proposal_id",
        "need_id",
        "items",
        "product_id",
        "revision",
        "status_history",
        "actor_id",
        "confirmation_proof",
    ],
)
def test_lead_patch_forbids_protected_fields(protected) -> None:
    from pydantic import ValidationError

    from ai_seller_core.api.v1.schemas import CustomerLeadStatusPatch

    with pytest.raises(ValidationError):
        CustomerLeadStatusPatch.model_validate(
            {"status": "in_progress", protected: "FORM_PRIVATE_SENTINEL"}
        )


async def _verify_lead_management_protocol(
    *,
    factory,
    message,
    reply,
    tool,
    provider,
    project_id,
    customer_id,
    session_id,
    product_ids,
    owner,
    account_id,
):
    from sqlalchemy import delete, event, update

    from ai_seller_core.api.auth import create_access_token
    from ai_seller_core.persistence.access_policy import scopes_for_role
    from ai_seller_core.persistence.application_models import AuditLog
    from ai_seller_core.persistence.catalog_models import Product
    from ai_seller_core.persistence.models import (
        AccountMembership,
        AgentRelease,
        DialogOperatorAssignment,
        DialogSession,
        Lead,
        Project,
        ProjectOperator,
        User,
        UserIdentity,
    )

    async def confirm(need, *, product=False):
        items = [{"product_id": product_ids[0], "quantity": 1}] if product else []
        await message(
            "I choose Samsung television 0" if product else f"Need {need}",
            tool("prepare_lead", {"need": need, "items": items, "new_need": True}),
            reply(business={"new_need": True, "need": need}),
        )
        await message("\u0414\u0430")
        async with factory() as db:
            lead = await db.scalar(
                select(Lead)
                .where(Lead.project_id == project_id, Lead.session_id == session_id)
                .order_by(Lead.created_at.desc(), Lead.id.desc())
                .limit(1)
            )
            assert lead is not None and lead.customer_confirmed
            return lead.id

    first_id = await confirm("Selected television for lead API", product=True)
    async with factory() as db, db.begin():
        first = await db.get(Lead, first_id)
        frozen = deepcopy(first.request_data)
        customer = await db.get(Customer, customer_id)
        original_profile = deepcopy(customer.profile)
        admin, operator, foreign_owner = User(), User(), User()
        db.add_all([admin, operator, foreign_owner])
        await db.flush()
        db.add_all(
            UserIdentity(user_id=u.id, identity_provider="bitrix", external_user_id=u.id)
            for u in (admin, operator, foreign_owner)
        )
        foreign_project = await db.scalar(select(Project).where(Project.account_id != account_id))
        foreign_customer = await resolve_customer_identity(
            db, project_id=foreign_project.id, channel_type="max", external_user_id="foreign"
        )
        db.add_all(
            [
                AccountMembership(account_id=account_id, user_id=admin.id, role="admin"),
                AccountMembership(
                    account_id=foreign_project.account_id, user_id=foreign_owner.id, role="owner"
                ),
            ]
        )
        member = AccountMembership(account_id=account_id, user_id=operator.id, role="operator")
        db.add(member)
        await db.flush()
        project_operator = ProjectOperator(
            account_id=account_id, project_id=project_id, membership_id=member.id
        )
        db.add(project_operator)
        db.add(
            DialogOperatorAssignment(
                session_id=session_id,
                account_id=account_id,
                project_id=project_id,
                membership_id=member.id,
            )
        )
        hidden_dialog = DialogSession(
            id=new_id(),
            project_id=project_id,
            channel_id="max:business",
            customer_id="max:101",
            customer_record_id=customer_id,
            external_chat_id="lead-api-unassigned",
            release_id=(await db.get(DialogSession, session_id)).release_id,
            state="closed",
        )
        release = await db.scalar(
            select(AgentRelease).where(AgentRelease.project_id == foreign_project.id)
        )
        foreign_dialog = DialogSession(
            id=new_id(),
            project_id=foreign_project.id,
            channel_id="max:business",
            customer_id="max:foreign",
            customer_record_id=foreign_customer.id,
            external_chat_id="lead-api-foreign",
            release_id=release.id,
            state="active",
        )
        sibling = Project(
            id=new_id(),
            account_id=account_id,
            locale="ru",
            timezone="Europe/Samara",
            settings={},
            status="active",
        )
        db.add_all([hidden_dialog, foreign_dialog, sibling])
        await db.flush()
        hidden = Lead(
            project_id=project_id,
            session_id=hidden_dialog.id,
            customer_id=customer_id,
            idempotency_key="lead-api-hidden",
            status="new",
            request_data={},
            customer_confirmed=False,
            consent_given=False,
        )
        foreign = Lead(
            project_id=foreign_project.id,
            session_id=foreign_dialog.id,
            customer_id=foreign_customer.id,
            idempotency_key="lead-api-foreign",
            status="new",
            request_data={},
            customer_confirmed=False,
            consent_given=False,
        )
        db.add_all([hidden, foreign])
        await db.flush()
        hidden_id, foreign_id = hidden.id, foreign.id
        foreign_project_id, foreign_account = foreign_project.id, foreign_project.account_id
        sibling_id = sibling.id
        member_id = member.id

    app = FastAPI()
    app.include_router(router)
    register_exception_handlers(app)

    async def session_override():
        async with factory() as db:
            yield db

    app.dependency_overrides[get_session] = session_override

    def auth(user, role, account=account_id, scopes=None):
        token = create_access_token(
            subject=user.id,
            account_id=account,
            scopes=scopes if scopes is not None else scopes_for_role(role),
        )
        return {"Authorization": f"Bearer {token}"}

    owner_headers = auth(owner, AccountRole.OWNER)
    admin_headers = auth(admin, AccountRole.ADMIN)
    op_headers = auth(operator, AccountRole.OPERATOR)
    reader_headers = auth(owner, AccountRole.OWNER, scopes=frozenset({"dialogs:read"}))
    writer_headers = auth(owner, AccountRole.OWNER, scopes=frozenset({"dialogs:write"}))
    foreign_headers = auth(foreign_owner, AccountRole.OWNER, foreign_account)
    prefix = f"/api/v1/projects/{project_id}"
    path = prefix + f"/leads/{first_id}"
    calls = len(provider.requests)

    async def audit_rows(lead_id=first_id):
        async with factory() as db:
            return (
                await db.scalars(
                    select(AuditLog)
                    .where(
                        AuditLog.project_id == project_id,
                        AuditLog.entity_id == lead_id,
                        AuditLog.action == "lead.status_changed",
                    )
                    .order_by(AuditLog.created_at, AuditLog.id)
                )
            ).all()

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:

        async def patch(status, revision, key, *, headers=owner_headers, url=path, extra=None):
            return await client.patch(
                url,
                headers={**headers, "If-Match": f'"{revision}"', "Idempotency-Key": key},
                json={"status": status, **(extra or {})},
            )

        initial_response = await client.get(path, headers=owner_headers)
        assert initial_response.status_code == 200, initial_response.text
        initial = initial_response.json()
        assert initial_response.headers["etag"] == '"1"'
        assert initial["status"] == "new" and initial["status_history"] == []
        assert initial["confirmation_source"] == "text"
        assert initial["proposal_id"] == initial["confirmation_proof"]["proposal_id"]
        assert initial["need_id"] == initial["confirmation_proof"]["need_id"]
        assert initial["channel_id"] == "max:business"
        assert initial["customer_url"] == prefix + f"/customers/{customer_id}"
        assert initial["messages_url"] == f"/api/v1/dialogs/{session_id}/messages"
        assert initial["items"][0]["product_id"] == product_ids[0]
        proof = deepcopy(initial["confirmation_proof"])
        items_snapshot = deepcopy(initial["items"])
        for value in original_profile.values():
            assert str(value) not in initial_response.text
        assert (await client.get(initial["messages_url"], headers=owner_headers)).status_code == 200
        assert (await client.get(initial["customer_url"], headers=owner_headers)).status_code == 200
        assert (await client.get(path, headers=op_headers)).status_code == 200
        assert (await client.get(prefix, headers=op_headers)).status_code == 403
        assert (
            await patch("in_progress", 1, "reader-denied", headers=reader_headers)
        ).status_code == 403

        for url, headers in (
            (prefix + f"/leads/{hidden_id}", op_headers),
            (prefix + f"/leads/{foreign_id}", owner_headers),
            (f"/api/v1/projects/{foreign_project_id}/leads/{foreign_id}", owner_headers),
            (f"/api/v1/projects/{sibling_id}/leads/{first_id}", owner_headers),
            (prefix + f"/leads/{new_id()}", owner_headers),
        ):
            response = await client.patch(url, headers=headers, json={"status": "in_progress"})
            assert response.status_code == 404, response.text
        assert (
            await client.get(
                f"/api/v1/projects/{foreign_project_id}/leads/{foreign_id}", headers=foreign_headers
            )
        ).status_code == 200

        for headers, expected in (
            (owner_headers, 428),
            ({**owner_headers, "If-Match": '"1"'}, 428),
            ({**owner_headers, "Idempotency-Key": "missing-revision"}, 428),
            ({**owner_headers, "If-Match": "*", "Idempotency-Key": "wildcard"}, 422),
            ({**owner_headers, "If-Match": 'W/"1"', "Idempotency-Key": "weak"}, 422),
            ({**owner_headers, "If-Match": '"0"', "Idempotency-Key": "zero"}, 422),
            ({**owner_headers, "If-Match": '"1"', "Idempotency-Key": " "}, 422),
        ):
            response = await client.patch(path, headers=headers, json={"status": "in_progress"})
            assert response.status_code == expected, response.text
        for n, body in enumerate(
            (
                {},
                {"status": "shipped"},
                {"status": "booked"},
                {"status": None},
                {"status": True},
                {"status": "FORM_PRIVATE_INVALID_STATUS"},
                *(
                    {"status": "in_progress", key: "FORM_PRIVATE_SENTINEL"}
                    for key in (
                        "customer_confirmed",
                        "consent_given",
                        "request_data",
                        "customer_id",
                        "project_id",
                        "session_id",
                        "proposal_id",
                        "need_id",
                        "items",
                        "product_id",
                        "revision",
                        "status_history",
                        "actor_id",
                        "confirmation_proof",
                    )
                ),
            )
        ):
            response = await client.patch(
                path,
                headers={**owner_headers, "If-Match": '"1"', "Idempotency-Key": f"forged-{n}"},
                json=body,
            )
            assert response.status_code == 422, response.text
            assert "FORM_PRIVATE" not in response.text
        assert (await patch("completed", 1, "skip-processing")).status_code == 409
        assert await audit_rows() == []
        changed = await patch("in_progress", 1, "operator-first", headers=op_headers)
        assert changed.status_code == 200, changed.text
        started = changed.json()
        assert changed.headers["etag"] == '"2"'
        assert started["confirmation_proof"] == proof and started["items"] == items_snapshot
        assert started["customer_confirmed"] and started["consent_given"]
        assert len(started["status_history"]) == 1
        entry = started["status_history"][0]
        assert (entry["from_status"], entry["to_status"], entry["revision"]) == (
            "new",
            "in_progress",
            2,
        )
        assert (entry["actor_id"], entry["actor_role"], entry["origin"]) == (
            operator.id,
            "operator",
            "staff",
        )
        again = await patch("in_progress", 1, "operator-first", headers=op_headers)
        assert again.status_code == 200 and again.json() == started
        assert (
            await patch("cancelled", 1, "operator-first", headers=op_headers)
        ).status_code == 409
        assert (await patch("in_progress", 1, "stale")).status_code == 409
        noop = await patch("in_progress", 2, "fresh-noop", headers=writer_headers)
        assert noop.status_code == 200 and noop.json() == started
        assert len(await audit_rows()) == 1

        raced = await asyncio.gather(
            patch("completed", 2, "owner-final"),
            patch("cancelled", 2, "admin-final", headers=admin_headers),
        )
        assert sorted(r.status_code for r in raced) == [200, 409], [r.text for r in raced]
        terminal = next(r for r in raced if r.status_code == 200).json()
        assert terminal["revision"] == 3 and len(terminal["status_history"]) == 2
        for target in (
            "new",
            "in_progress",
            ("cancelled" if terminal["status"] == "completed" else "completed"),
        ):
            denied = await patch(target, 3, f"terminal-{target}")
            assert denied.status_code == 409, denied.text
        final_noop = await patch(terminal["status"], 3, "terminal-noop")
        assert final_noop.status_code == 200 and final_noop.json() == terminal
        lost_response = await patch("in_progress", 1, "operator-first", headers=op_headers)
        assert lost_response.status_code == 200 and lost_response.json() == started
        assert lost_response.headers["etag"] == '"2"'
        current = await client.get(path, headers=owner_headers)
        assert current.json() == terminal and current.headers["etag"] == '"3"'
        assert len(await audit_rows()) == 2

        # Authorization is evaluated again even when an idempotency record exists.
        async with factory() as db, db.begin():
            await db.execute(
                delete(DialogOperatorAssignment).where(
                    DialogOperatorAssignment.session_id == session_id,
                    DialogOperatorAssignment.membership_id == member_id,
                )
            )
        denied_replay = await patch("in_progress", 1, "operator-first", headers=op_headers)
        assert denied_replay.status_code == 404
        assert (await client.get(path, headers=op_headers)).status_code == 404
        async with factory() as db, db.begin():
            db.add(
                DialogOperatorAssignment(
                    session_id=session_id,
                    account_id=account_id,
                    project_id=project_id,
                    membership_id=member_id,
                )
            )
            await db.execute(
                update(ProjectOperator)
                .where(
                    ProjectOperator.project_id == project_id,
                    ProjectOperator.membership_id == member_id,
                )
                .values(status="disabled")
            )
        assert (
            await patch("in_progress", 1, "operator-first", headers=op_headers)
        ).status_code == 404
        async with factory() as db, db.begin():
            await db.execute(
                update(ProjectOperator)
                .where(
                    ProjectOperator.project_id == project_id,
                    ProjectOperator.membership_id == member_id,
                )
                .values(status="active")
            )
            await db.execute(
                update(AccountMembership)
                .where(AccountMembership.id == member_id)
                .values(status="disabled")
            )
        assert (
            await patch("in_progress", 1, "operator-first", headers=op_headers)
        ).status_code in (401, 403)
        async with factory() as db, db.begin():
            await db.execute(
                update(AccountMembership)
                .where(AccountMembership.id == member_id)
                .values(status="active")
            )

        # Local processing of an older record does not fabricate buyer consent.
        hidden_path = prefix + f"/leads/{hidden_id}"
        cancelled = await patch("cancelled", 1, "closed-legacy-cancel", url=hidden_path)
        assert cancelled.status_code == 200, cancelled.text
        assert not cancelled.json()["customer_confirmed"] and not cancelled.json()["consent_given"]
        assert cancelled.json()["confirmation_proof"] is None
        assert (
            await patch("in_progress", 2, "closed-legacy-reopen", url=hidden_path)
        ).status_code == 409
        async with factory() as db, db.begin():
            assert (await db.get(DialogSession, hidden_dialog.id)).state == "closed"
            historical = Lead(
                project_id=project_id,
                session_id=hidden_dialog.id,
                customer_id=customer_id,
                idempotency_key="lead-api-legacy-processing",
                status="in_progress",
                request_data={},
                customer_confirmed=False,
                consent_given=False,
            )
            db.add(historical)
            await db.flush()
            historical_id = historical.id
        assert (
            await patch(
                "cancelled",
                1,
                "admin-legacy-cancel",
                headers=admin_headers,
                url=prefix + f"/leads/{historical_id}",
            )
        ).status_code == 200

        assert len(provider.requests) == calls
        # Live interests/profile/catalog changes cannot rewrite the accepted result.
        await message(
            "A separate unconfirmed consultation",
            reply(business={"new_need": True, "need": "LIVE_UNCONFIRMED_INTEREST"}),
        )
        async with factory() as db, db.begin():
            card = await db.get(Customer, customer_id)
            card.profile = {**card.profile, "name": "ChangedPrivateProfileName"}
            card.revision += 1
            (await db.get(Product, product_ids[0])).price = Decimal("9999")
        after_profile = await client.get(path, headers=owner_headers)
        assert after_profile.json()["confirmation_proof"] == proof
        assert after_profile.json()["items"] == items_snapshot
        assert after_profile.json()["status_history"] == terminal["status_history"]
        assert "ChangedPrivateProfileName" not in after_profile.text
        card = (await client.get(initial["customer_url"], headers=owner_headers)).json()
        assert any(
            n["description"] == "LIVE_UNCONFIRMED_INTEREST" for n in card["summary"]["needs"]
        )
        assert any(
            r["id"] == first_id and r["parameters"]["lead_id"] == first_id
            for r in card["summary"]["confirmed_results"]
        )
        async with factory() as db:
            assert (await db.get(Lead, first_id)).request_data == frozen

        # Audit failure rolls back the status, revision and idempotency claim.
        second_id = await confirm("Rollback service for lead API")
        second_calls = len(provider.requests)
        second_path = prefix + f"/leads/{second_id}"

        def reject_audit(_mapper, _connection, target):
            if target.action == "lead.status_changed" and target.entity_id == second_id:
                raise RuntimeError("lead status audit rollback probe")

        event.listen(AuditLog, "before_insert", reject_audit)
        try:
            with pytest.raises(RuntimeError, match="audit rollback probe"):
                await patch("in_progress", 1, "rollback-retry", url=second_path)
        finally:
            event.remove(AuditLog, "before_insert", reject_audit)
        async with factory() as db:
            restored = await db.get(Lead, second_id)
            assert restored.status == "new" and restored.revision == 1
        assert await audit_rows(second_id) == []
        retry = await patch("in_progress", 1, "rollback-retry", url=second_path)
        assert retry.status_code == 200 and retry.json()["revision"] == 2
        double = await asyncio.gather(
            patch("completed", 2, "same-command", url=second_path),
            patch("completed", 2, "same-command", url=second_path),
        )
        assert all(r.status_code == 200 for r in double), [r.text for r in double]
        assert double[0].json() == double[1].json()
        assert double[0].json()["status"] == "completed"
        assert len(await audit_rows(second_id)) == 2

        # Existing list filters/pagination and the same dialog area apply to PATCH.
        pages, cursor = [], None
        for _ in range(10):
            params = {"limit": 1}
            if cursor:
                params["cursor"] = cursor
            page_response = await client.get(
                prefix + "/leads", headers=owner_headers, params=params
            )
            assert page_response.status_code == 200, page_response.text
            page = page_response.json()
            pages.extend(page["items"])
            cursor = page["next_cursor"]
            if not cursor:
                break
        assert {r["id"] for r in pages} == {first_id, second_id, hidden_id, historical_id}
        assert len(pages) == 4
        operator_list = await client.get(prefix + "/leads", headers=op_headers)
        assert {r["id"] for r in operator_list.json()["items"]} == {first_id, second_id}
        filtered = await client.get(
            prefix + "/leads",
            headers=owner_headers,
            params={"status": "completed", "session_id": session_id, "customer_id": customer_id},
        )
        assert filtered.status_code == 200
        assert all(r["status"] == "completed" for r in filtered.json()["items"])
        assert second_id in {r["id"] for r in filtered.json()["items"]}
        for params in (
            {"customer_id": new_id()},
            {"session_id": foreign_dialog.id},
        ):
            assert (
                await client.get(prefix + "/leads", headers=owner_headers, params=params)
            ).status_code == 404
        for params in ({"limit": 101}, {"status": "paid"}, {"cursor": "not-a-cursor"}):
            assert (
                await client.get(prefix + "/leads", headers=owner_headers, params=params)
            ).status_code == 422

        audits = (await audit_rows()) + (await audit_rows(second_id))
        assert len(audits) == 4
        for entry in audits:
            assert set(entry.diff) == {"from_status", "to_status", "revision", "actor_role"}
            serialized = json.dumps(entry.diff)
            assert all(str(v) not in serialized for v in original_profile.values())
        async with factory() as db:
            identity = await db.scalar(
                select(CustomerIdentity).where(CustomerIdentity.customer_id == customer_id)
            )
            assert identity.verification_status == "unverified"
        assert len(provider.requests) == second_calls
