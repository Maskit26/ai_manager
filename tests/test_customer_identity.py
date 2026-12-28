import asyncio
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from alembic import command
from alembic.config import Config
from fastapi import FastAPI
from sqlalchemy import func, select, text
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
from ai_seller_core.dialog.session_service import close_session, open_or_resume_session
from ai_seller_core.dialog.settings import DEFAULT_DIALOG_SETTINGS, CollectionSettingsPatch
from ai_seller_core.jobs import inbox_handler
from ai_seller_core.jobs.development_handlers import ApiEventDecoder, IdentityMessageSanitizer
from ai_seller_core.jobs.inbox import ingest_channel_event
from ai_seller_core.persistence.access_policy import AccountRole, Principal
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.catalog_models import CustomerContactCollection
from ai_seller_core.persistence.customer_service import (
    CustomerIdentityMismatch,
    CustomerLimitExceeded,
    bind_session_customer,
    resolve_customer_identity,
    resolve_inbound_customer,
    update_collection_settings,
)
from ai_seller_core.persistence.models import (
    Account,
    AccountMembership,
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
    User,
    UserIdentity,
    new_id,
)
from ai_seller_core.persistence.project_deletion import _delete_project_rows
from ai_seller_core.persistence.session_lease import release_session_lease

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


def test_customer_collection_postgresql() -> None:
    settings = Settings()
    assert settings.app_env == "production"

    async def verify() -> None:
        schema = f"customer_collection_{uuid4().hex}"
        engine = create_async_engine(
            settings.database_url.get_secret_value(),
            hide_parameters=True,
            pool_size=4,
            max_overflow=0,
            connect_args={
                "server_settings": {
                    "search_path": schema,
                    "application_name": "customer-collection-live",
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
