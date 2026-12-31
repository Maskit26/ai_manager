import asyncio
from copy import deepcopy
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError
from sqlalchemy import func, insert, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.api.auth import get_current_principal
from ai_seller_core.api.error_handlers import register_exception_handlers
from ai_seller_core.api.v1.router import router as v1_router
from ai_seller_core.core.config import Settings
from ai_seller_core.dialog.settings import DEFAULT_DIALOG_SETTINGS
from ai_seller_core.jobs import inbox_handler
from ai_seller_core.jobs.delivery import DeliveryRetryableError
from ai_seller_core.jobs.development_handlers import build_development_handlers
from ai_seller_core.jobs.worker import Worker
from ai_seller_core.persistence.access_policy import AccountRole, Principal
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.escalation_service import handoff_dialog_to_operator
from ai_seller_core.persistence.models import (
    Account,
    AccountMembership,
    Agent,
    AgentRelease,
    BackgroundJob,
    Channel,
    ChatMessage,
    DialogOperatorAssignment,
    DialogSession,
    Escalation,
    InboxEvent,
    OutboxMessage,
    Project,
    ProjectDialogSettings,
    ProjectOperator,
    User,
)

ROOT = Path(__file__).resolve().parents[1]


def _upgrade_head(sync_connection, schema: str) -> None:
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "migrations"))
    dialect = sync_connection.dialect
    original_default_schema = dialect.default_schema_name
    dialect.default_schema_name = schema
    try:
        config.attributes["connection"] = sync_connection.execution_options(
            schema_translate_map={None: schema}
        )
        command.upgrade(config, "head")
    finally:
        dialect.default_schema_name = original_default_schema


class _TestChannelSender:
    def __init__(self) -> None:
        self.failed_once = False

    async def send(
        self,
        *,
        project_id: str,
        channel_id: str,
        destination: str,
        payload: dict[str, Any],
        idempotency_key: str,
    ) -> str:
        if not self.failed_once:
            self.failed_once = True
            raise DeliveryRetryableError("Temporary MAX connection failure")
        return f"test:{idempotency_key}"


def test_authenticated_dialog_api_and_development_worker(monkeypatch) -> None:
    try:
        database_url = Settings().database_url.get_secret_value()
    except ValidationError:
        pytest.skip("Configure DATABASE_URL for PostgreSQL dialog API tests")

    async def run() -> None:
        admin_engine = create_async_engine(database_url)
        schema = f"test_dialog_api_{uuid4().hex}"
        async with admin_engine.begin() as connection:
            await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
            await connection.execute(
                text(
                    f'CREATE TABLE "{schema}".alembic_version '
                    "(version_num VARCHAR(32) NOT NULL, "
                    "CONSTRAINT alembic_version_pkc PRIMARY KEY (version_num))"
                )
            )

        engine = create_async_engine(
            database_url,
            connect_args={"server_settings": {"search_path": f"{schema},public"}},
        )
        try:
            async with engine.begin() as connection:
                await connection.run_sync(_upgrade_head, schema)

            session_factory = async_sessionmaker(engine, expire_on_commit=False)
            account_id = str(uuid4())
            project_id = str(uuid4())
            principal_user_id = str(uuid4())
            channel_id = "max:test-channel"
            async with session_factory() as session, session.begin():
                await session.execute(insert(Account).values(id=account_id, status="active"))
                await session.execute(insert(User).values(id=principal_user_id))
                await session.execute(
                    insert(Project).values(
                        id=project_id,
                        account_id=account_id,
                        locale="en",
                        timezone="UTC",
                        settings={},
                        status="active",
                    )
                )
                test_dialog_settings = deepcopy(DEFAULT_DIALOG_SETTINGS)
                test_dialog_settings["schedule"]["enabled"] = False
                await session.execute(
                    insert(ProjectDialogSettings).values(
                        project_id=project_id,
                        revision=1,
                        settings=test_dialog_settings,
                    )
                )
                await session.execute(
                    insert(Channel).values(
                        project_id=project_id,
                        channel_id=channel_id,
                    )
                )
                agent = Agent(
                    id=str(uuid4()),
                    project_id=project_id,
                    status="draft",
                )
                session.add(agent)
                await session.flush()
                release = AgentRelease(
                    id=str(uuid4()),
                    project_id=project_id,
                    agent_id=agent.id,
                    version=1,
                    snapshot={
                        "response_settings": {
                            "unmatched_action": "handoff_to_operator",
                        },
                        "scenario_graph": {
                            "schema_version": 1,
                            "groups": [{"id": "default", "name": "Default"}],
                            "scenarios": [
                                {
                                    "id": "default",
                                    "group_id": "default",
                                    "enabled": True,
                                    "priority": 0,
                                    "entry_node_id": "trigger",
                                    "nodes": [
                                        {
                                            "id": "trigger",
                                            "type": "trigger",
                                            "event": "message.received",
                                        },
                                        {
                                            "id": "reply",
                                            "type": "action",
                                            "action": "send_message",
                                            "text_variants": ["Development-mode response."],
                                        },
                                        {"id": "end", "type": "end"},
                                    ],
                                    "edges": [
                                        {"source": "trigger", "target": "reply"},
                                        {"source": "reply", "target": "end"},
                                    ],
                                }
                            ],
                        },
                    },
                )
                session.add(release)
                await session.flush()
                agent.active_release_id = release.id
                agent.status = "active"

            principal = Principal(
                user_id=principal_user_id,
                account_id=account_id,
                role=AccountRole.ADMIN,
                scopes=frozenset(
                    {"dialogs:read", "dialogs:write", "projects:read", "projects:write"}
                ),
            )
            current_principal = [principal]
            app = FastAPI()
            register_exception_handlers(app)
            app.include_router(v1_router)
            assert "/api/v1/projects/{project_id}/dialogs" in app.openapi()["paths"]
            assert "/api/v1/dialogs/{dialog_id}/messages" in app.openapi()["paths"]
            assert (
                "/api/v1/dialogs/{dialog_id}/escalation/resolve"
                in app.openapi()["paths"]
            )
            assert (
                "/api/v1/dialogs/{dialog_id}/escalation/accept"
                in app.openapi()["paths"]
            )
            assert (
                "/api/v1/dialogs/{dialog_id}/escalations/{escalation_id}/claim"
                in app.openapi()["paths"]
            )
            assert "/api/v1/projects/{project_id}/escalations" in app.openapi()["paths"]

            async def override_session():
                async with session_factory() as session:
                    yield session

            app.dependency_overrides[get_session] = override_session
            app.dependency_overrides[get_current_principal] = lambda: current_principal[0]

            monkeypatch.setattr(inbox_handler, "SessionFactory", session_factory)
            outbox_sender = _TestChannelSender()
            handlers = build_development_handlers(
                worker_id="dialog-test-worker",
                lease_seconds=10,
                session_factory=session_factory,
                outbox_sender=outbox_sender,
            )

            async def run_worker(queue: str, operation_id: str | None = None) -> None:
                worker = Worker(
                    queue=queue,
                    handlers=handlers,
                    worker_id=f"test-{queue}",
                    settings=SimpleNamespace(
                        job_poll_interval_seconds=0.01,
                        job_lease_seconds=10,
                    ),
                    session_factory=session_factory,
                )
                stop_event = asyncio.Event()
                worker_task = asyncio.create_task(worker.run(stop_event))
                while True:
                    async with session_factory() as session:
                        statement = select(BackgroundJob.status).where(
                            BackgroundJob.queue == queue
                        )
                        if operation_id is not None:
                            statement = statement.where(BackgroundJob.id == operation_id)
                        states = (
                            await session.scalars(statement)
                        ).all()
                    if operation_id is not None and not states:
                        stop_event.set()
                        await worker_task
                        raise AssertionError(f"Dialog worker did not find operation {operation_id}")
                    if "dead_letter" in states:
                        stop_event.set()
                        await worker_task
                        raise AssertionError(f"Dialog worker dead-lettered a {queue} job")
                    if all(state == "completed" for state in states):
                        stop_event.set()
                        await worker_task
                        return
                    await asyncio.sleep(0.01)

            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as client:
                # --- inbound message tests (require worker) ---
                # This smoke test exercises a returning buyer after an explicit
                # form skip; collection/gate behaviour has its own server tests.
                from sqlalchemy import null

                from ai_seller_core.persistence.catalog_models import (
                    CustomerConsentVersion,
                    CustomerContactCollection,
                    CustomerIdentity,
                )
                from ai_seller_core.persistence.customer_service import resolve_customer_identity

                async with session_factory() as session, session.begin():
                    customer = await resolve_customer_identity(
                        session, project_id=project_id, channel_type="max", external_user_id="101"
                    )
                    identity = await session.scalar(select(CustomerIdentity).where(
                        CustomerIdentity.project_id == project_id,
                        CustomerIdentity.customer_id == customer.id,
                    ))
                    previous_dialog = DialogSession(
                        id=str(uuid4()), project_id=project_id, channel_id=channel_id,
                        customer_id="max:101", customer_record_id=customer.id,
                        external_chat_id="max:chat:1", release_id=release.id, state="active",
                    )
                    session.add(previous_dialog)
                    session.add(CustomerConsentVersion(
                        project_id=project_id, version="smoke-v1", text="Smoke-test consent",
                    ))
                    await session.flush()
                    session.add(CustomerContactCollection(
                        project_id=project_id, customer_id=customer.id, identity_id=identity.id,
                        channel_id=channel_id, session_id=previous_dialog.id,
                        dialog_generation=0, schema_revision=1, consent_version="smoke-v1",
                        status="skipped", next_field=null(), skipped_at=datetime.now(UTC),
                        context_nonce=str(uuid4()),
                        context_expires_at=datetime.now(UTC) + timedelta(minutes=5),
                    ))

                request_body = {
                    "channel_id": channel_id,
                    "customer_id": "max:101",
                    "external_chat_id": "max:chat:1",
                    "external_message_id": "external-message-1",
                    "text": "hello test-onboarding-server-secret-32-chars",
                }
                headers = {"Idempotency-Key": "inbound-message-1"}
                accepted = await client.post(
                    f"/api/v1/projects/{project_id}/dialogs",
                    json=request_body,
                    headers=headers,
                )
                assert accepted.status_code == 202
                assert "test-onboarding-server-secret-32-chars" not in accepted.text
                first_response = accepted.json()
                replay = await client.post(
                    f"/api/v1/projects/{project_id}/dialogs",
                    json=request_body,
                    headers=headers,
                )
                assert replay.status_code == 202
                assert replay.json() == first_response
                conflict = await client.post(
                    f"/api/v1/projects/{project_id}/dialogs",
                    json={**request_body, "text": "changed request body"},
                    headers=headers,
                )
                assert conflict.status_code == 409
                assert conflict.json()["error"]["code"] == "idempotency_conflict"
                async with session_factory() as session:
                    inbox_count = await session.scalar(
                        select(func.count())
                        .select_from(InboxEvent)
                        .where(
                            InboxEvent.project_id == project_id,
                            InboxEvent.provider_event_id == headers["Idempotency-Key"],
                        )
                    )
                    inbound_job_count = await session.scalar(
                        select(func.count())
                        .select_from(BackgroundJob)
                        .where(
                            BackgroundJob.project_id == project_id,
                            BackgroundJob.queue == "inbound_dialog",
                            BackgroundJob.idempotency_key == f"inbox:{first_response['event_id']}",
                        )
                    )
                assert inbox_count == 1
                assert inbound_job_count == 1

                await run_worker("inbound_dialog")
                await run_worker("outbound_delivery")

                async with session_factory() as session, session.begin():
                    dialog = await session.scalar(
                        select(DialogSession).where(DialogSession.project_id == project_id)
                    )
                    assert dialog is not None
                    dialog_id = dialog.id
                    session.add(
                        AccountMembership(
                            id=str(uuid4()),
                            account_id=account_id,
                            user_id=principal_user_id,
                            role="admin",
                            status="active",
                        )
                    )

                listed = await client.get(f"/api/v1/projects/{project_id}/dialogs?state=active")
                assert listed.status_code == 200
                assert [item["id"] for item in listed.json()["items"]] == [dialog_id]

                history = await client.get(
                    f"/api/v1/dialogs/{dialog_id}/messages?limit=1"
                )
                assert history.status_code == 200
                assert history.json()["items"]
                newest_seen_id = history.json()["items"][-1]["id"]
                assert history.json()["last_read_message_id"] == newest_seen_id
                if history.json()["next_cursor"] is not None:
                    older_history = await client.get(
                        f"/api/v1/dialogs/{dialog_id}/messages",
                        params={"limit": 1, "cursor": history.json()["next_cursor"]},
                    )
                    assert older_history.status_code == 200
                    assert older_history.json()["last_read_message_id"] == newest_seen_id

                operator_message = await client.post(
                    f"/api/v1/dialogs/{dialog_id}/messages",
                    json={"text": "operator reply"},
                    headers={"Idempotency-Key": "operator-message-1"},
                )
                assert operator_message.status_code == 202
                await run_worker("inbound_dialog")
                await run_worker("outbound_delivery")

                note = await client.post(
                    f"/api/v1/dialogs/{dialog_id}/notes",
                    json={"text": "internal note"},
                    headers={"Idempotency-Key": "system-note-1"},
                )
                assert note.status_code == 202
                await run_worker("inbound_dialog")

                history = await client.get(f"/api/v1/dialogs/{dialog_id}/messages?limit=2")
                assert history.status_code == 200
                first_page = history.json()
                assert len(first_page["items"]) == 2
                assert first_page["next_cursor"]
                second_page = await client.get(
                    f"/api/v1/dialogs/{dialog_id}/messages",
                    params={"limit": 2, "cursor": first_page["next_cursor"]},
                )
                assert second_page.status_code == 200
                assert len(second_page.json()["items"]) == 2
                assert second_page.json()["next_cursor"] is None
                invalid_cursor = await client.get(
                    f"/api/v1/dialogs/{dialog_id}/messages?cursor=not-a-cursor"
                )
                assert invalid_cursor.status_code == 422
                invalid_low_limit = await client.get(
                    f"/api/v1/dialogs/{dialog_id}/messages?limit=0"
                )
                invalid_high_limit = await client.get(
                    f"/api/v1/dialogs/{dialog_id}/messages?limit=101"
                )
                assert invalid_low_limit.status_code == 422
                assert invalid_high_limit.status_code == 422

                current_principal[0] = Principal(
                    user_id=str(uuid4()),
                    account_id=str(uuid4()),
                    role=AccountRole.ADMIN,
                    scopes=frozenset({"dialogs:read"}),
                )
                forbidden = await client.get(f"/api/v1/dialogs/{dialog_id}")
                assert forbidden.status_code == 404

            async with session_factory() as session:
                messages = (
                    await session.scalars(
                        select(ChatMessage).where(ChatMessage.session_id == dialog_id)
                    )
                ).all()
                assert {message.role for message in messages} == {
                    "user",
                    "assistant",
                    "operator",
                    "system",
                }
                assert (
                    await session.scalar(
                        select(ChatMessage.delivery_status).where(
                            ChatMessage.session_id == dialog_id,
                            ChatMessage.role == "operator",
                        )
                    )
                ) == "sent"
                assert (
                    await session.scalar(
                        select(ChatMessage.delivery_status).where(
                            ChatMessage.session_id == dialog_id,
                            ChatMessage.role == "system",
                        )
                    )
                ) == "not_required"
                outbox_messages = (
                    await session.scalars(
                        select(OutboxMessage).where(OutboxMessage.session_id == dialog_id)
                    )
                ).all()
                assert len(outbox_messages) == 2
                assert all(message.status == "delivered" for message in outbox_messages)
                assert all(
                    message.remote_message_id is not None for message in outbox_messages
                )
                assert sorted(message.attempts for message in outbox_messages) == [1, 2]
                assert outbox_sender.failed_once

                failed_outbox = outbox_messages[0]
                async with session_factory() as update_session, update_session.begin():
                    delivery_job = await update_session.scalar(
                        select(BackgroundJob)
                        .where(
                            BackgroundJob.project_id == project_id,
                            BackgroundJob.idempotency_key
                            == f"outbox:{failed_outbox.idempotency_key}",
                        )
                        .with_for_update()
                    )
                    assert delivery_job is not None
                    delivery_job.status = "processing"
                    delivery_job.lease_owner = "test-outbound_delivery"
                    delivery_job.attempts = delivery_job.max_attempts

                    failed_outbox_row = await update_session.scalar(
                        select(OutboxMessage)
                        .where(
                            OutboxMessage.project_id == project_id,
                            OutboxMessage.id == failed_outbox.id,
                        )
                        .with_for_update()
                    )
                    assert failed_outbox_row is not None
                    failed_outbox_row.status = "retrying"
                    failed_chat_message = await update_session.scalar(
                        select(ChatMessage)
                        .where(
                            ChatMessage.project_id == project_id,
                            ChatMessage.session_id == dialog_id,
                            ChatMessage.id == failed_outbox_row.chat_message_id,
                        )
                        .with_for_update()
                    )
                    assert failed_chat_message is not None
                    failed_chat_message.delivery_status = "retrying"
                    delivery_job_id = delivery_job.id

                worker = Worker(
                    queue="outbound_delivery",
                    handlers=handlers,
                    worker_id="test-outbound_delivery",
                    settings=SimpleNamespace(
                        job_poll_interval_seconds=0.01,
                        job_lease_seconds=10,
                    ),
                    session_factory=session_factory,
                )
                await worker._fail(delivery_job_id, "MAX retry limit reached")
                async with session_factory() as verify_session:
                    assert (
                        await verify_session.scalar(
                            select(BackgroundJob.status).where(
                                BackgroundJob.id == delivery_job_id
                            )
                        )
                    ) == "dead_letter"
                    assert (
                        await verify_session.scalar(
                            select(OutboxMessage.status).where(
                                OutboxMessage.id == failed_outbox.id
                            )
                        )
                    ) == "failed"
                    assert (
                        await verify_session.scalar(
                            select(ChatMessage.delivery_status).where(
                                ChatMessage.id == failed_outbox.chat_message_id
                            )
                        )
                    ) == "failed"
            operator_user_id = str(uuid4())
            operator_membership_id = str(uuid4())
            project_member_user_id = str(uuid4())
            project_member_membership_id = str(uuid4())
            async with session_factory() as session, session.begin():
                session.add(User(id=operator_user_id))
                session.add(User(id=project_member_user_id))
                await session.flush()
                session.add(
                    AccountMembership(
                        id=operator_membership_id,
                        account_id=account_id,
                        user_id=operator_user_id,
                        role="operator",
                        status="active",
                    )
                )
                session.add(
                    AccountMembership(
                        id=project_member_membership_id,
                        account_id=account_id,
                        user_id=project_member_user_id,
                        role="operator",
                        status="active",
                    )
                )
                await session.flush()
                session.add(
                    ProjectOperator(
                        id=str(uuid4()),
                        account_id=account_id,
                        project_id=project_id,
                        membership_id=operator_membership_id,
                        status="active",
                    )
                )
                session.add(
                    ProjectOperator(
                        id=str(uuid4()),
                        account_id=account_id,
                        project_id=project_id,
                        membership_id=project_member_membership_id,
                        status="active",
                    )
                )
                dialog = await session.scalar(
                    select(DialogSession).where(DialogSession.id == dialog_id)
                )
                assert dialog is not None
                escalation = await handoff_dialog_to_operator(
                    session,
                    account_id=account_id,
                    project_id=project_id,
                    session_id=dialog_id,
                    reason="operator_requested",
                    summary="The customer requested an operator.",
                    occurred_at=datetime.now(UTC),
                )
                assert dialog.automation_paused
                escalation.assignee_membership_id = operator_membership_id
                escalation.offer_accepted_at = datetime.now(UTC)
                session.add(
                    DialogOperatorAssignment(
                        session_id=dialog_id,
                        account_id=account_id,
                        project_id=project_id,
                        membership_id=operator_membership_id,
                    )
                )

            current_principal[0] = Principal(
                user_id=str(uuid4()),
                account_id=account_id,
                role=AccountRole.OPERATOR,
                scopes=frozenset({"dialogs:read", "dialogs:write"}),
            )
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as outsider_client:
                outsider_resolve = await outsider_client.post(
                    f"/api/v1/dialogs/{dialog_id}/escalation/resolve",
                    headers={"Idempotency-Key": "escalation-finish-outsider-1"},
                )
            assert outsider_resolve.status_code == 403

            current_principal[0] = Principal(
                user_id=project_member_user_id,
                account_id=account_id,
                role=AccountRole.OPERATOR,
                scopes=frozenset({"dialogs:read", "dialogs:write"}),
            )
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as finish_client:
                finished = await finish_client.post(
                    f"/api/v1/dialogs/{dialog_id}/escalation/resolve",
                    headers={"Idempotency-Key": "escalation-finish-1"},
                )
            current_principal[0] = Principal(
                user_id=principal_user_id,
                account_id=account_id,
                role=AccountRole.ADMIN,
                scopes=frozenset({"dialogs:read", "dialogs:write"}),
            )
            assert finished.status_code == 202
            operation_id = finished.json()["operation_id"]
            await run_worker("outbound_delivery", operation_id=operation_id)
            async with session_factory() as session:
                dialog = await session.scalar(
                    select(DialogSession).where(DialogSession.id == dialog_id)
                )
                escalation = await session.scalar(
                    select(Escalation).where(Escalation.session_id == dialog_id)
                )
                assignment = await session.scalar(
                    select(DialogOperatorAssignment).where(
                        DialogOperatorAssignment.session_id == dialog_id
                    )
                )
                final_message = await session.scalar(
                    select(ChatMessage).where(
                        ChatMessage.session_id == dialog_id,
                        ChatMessage.role == "operator",
                        ChatMessage.content["text"].astext == "Спасибо за обращение!",
                    )
                )
                operation = await session.get(BackgroundJob, operation_id)
                final_outbox = (
                    await session.scalars(
                        select(OutboxMessage).where(
                            OutboxMessage.chat_message_id == final_message.id
                        )
                    )
                ).one_or_none() if final_message is not None else None
                assert dialog is not None and not dialog.automation_paused
                assert escalation is not None and escalation.status == "resolved"
                assert escalation.assignee_membership_id is None
                assert assignment is None
                assert final_message is not None
                assert final_outbox is not None and final_outbox.status == "delivered"
                assert operation is not None and operation.status == "completed"
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as status_client:
                operation_status = await status_client.get(
                    f"/api/v1/operations/{operation_id}"
                )
                assert operation_status.status_code == 200
                assert operation_status.json()["status"] == "succeeded"
                current_principal[0] = Principal(
                    user_id=str(uuid4()),
                    account_id=account_id,
                    role=AccountRole.OPERATOR,
                    scopes=frozenset({"dialogs:read"}),
                )
                unauthorized_operation_status = await status_client.get(
                    f"/api/v1/operations/{operation_id}"
                )
                assert unauthorized_operation_status.status_code == 404
            current_principal[0] = principal

            async with session_factory() as session, session.begin():
                timeout_escalation = await handoff_dialog_to_operator(
                    session,
                    account_id=account_id,
                    project_id=project_id,
                    session_id=dialog_id,
                    reason="operator_requested",
                    summary="The customer requested an operator.",
                    occurred_at=datetime.now(UTC),
                )
                timeout_escalation.assignee_membership_id = operator_membership_id
                timeout_escalation.offer_accepted_at = datetime.now(UTC)
                session.add(
                    DialogOperatorAssignment(
                        session_id=dialog_id,
                        account_id=account_id,
                        project_id=project_id,
                        membership_id=operator_membership_id,
                    )
                )
                timeout_escalation_id = timeout_escalation.id

            current_principal[0] = Principal(
                user_id=operator_user_id,
                account_id=account_id,
                role=AccountRole.OPERATOR,
                scopes=frozenset({"dialogs:read", "dialogs:write"}),
            )
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as operator_client:
                operator_reply = await operator_client.post(
                    f"/api/v1/dialogs/{dialog_id}/messages",
                    json={"text": "Operator reply"},
                    headers={"Idempotency-Key": "operator-idle-reply-1"},
                )
            assert operator_reply.status_code == 202
            await run_worker("inbound_dialog", operation_id=operator_reply.json()["job_id"])
            async with session_factory() as session:
                operator_message_row = await session.scalar(
                    select(ChatMessage).where(
                        ChatMessage.session_id == dialog_id,
                        ChatMessage.role == "operator",
                        ChatMessage.content["text"].astext == "Operator reply",
                    )
                )
                assert operator_message_row is not None
                operator_outbox = await session.scalar(
                    select(OutboxMessage).where(
                        OutboxMessage.chat_message_id == operator_message_row.id
                    )
                )
                assert operator_outbox is not None
                operator_delivery_job = await session.scalar(
                    select(BackgroundJob).where(
                        BackgroundJob.kind == "deliver_outbox_message",
                        BackgroundJob.payload["outbox_id"].astext
                        == operator_outbox.id,
                    )
                )
                assert operator_delivery_job is not None
                operator_delivery_job_id = operator_delivery_job.id
            await run_worker(
                "outbound_delivery", operation_id=operator_delivery_job_id
            )

            async with session_factory() as session, session.begin():
                timeout_jobs = (
                    await session.scalars(
                        select(BackgroundJob).where(
                            BackgroundJob.kind == "close_escalation_after_operator_idle"
                        )
                    )
                ).all()
                first_timeout_job = next(
                    job
                    for job in timeout_jobs
                    if job.payload.get("escalation_id") == timeout_escalation_id
                )
                timeout_delay_seconds = (
                    first_timeout_job.available_at - first_timeout_job.created_at
                ).total_seconds()
                assert 295 <= timeout_delay_seconds <= 305
                first_timeout_job_id = first_timeout_job.id
                first_timeout_job.available_at = datetime.now(UTC)
                session.add(
                    ChatMessage(
                        project_id=project_id,
                        session_id=dialog_id,
                        channel_id=channel_id,
                        role="user",
                        content={"text": "Customer replied"},
                        created_at=datetime.now(UTC),
                    )
                )
            await run_worker("inbound_dialog", operation_id=first_timeout_job_id)

            async with session_factory() as session:
                still_open = await session.scalar(
                    select(Escalation).where(Escalation.id == timeout_escalation_id)
                )
                assert still_open is not None and still_open.status == "open"

            current_principal[0] = Principal(
                user_id=operator_user_id,
                account_id=account_id,
                role=AccountRole.OPERATOR,
                scopes=frozenset({"dialogs:read", "dialogs:write"}),
            )
            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as operator_client:
                second_operator_reply = await operator_client.post(
                    f"/api/v1/dialogs/{dialog_id}/messages",
                    json={"text": "Operator replied again"},
                    headers={"Idempotency-Key": "operator-idle-reply-2"},
                )
            assert second_operator_reply.status_code == 202
            await run_worker(
                "inbound_dialog",
                operation_id=second_operator_reply.json()["job_id"],
            )
            async with session_factory() as session:
                second_operator_message_row = await session.scalar(
                    select(ChatMessage).where(
                        ChatMessage.session_id == dialog_id,
                        ChatMessage.role == "operator",
                        ChatMessage.content["text"].astext
                        == "Operator replied again",
                    )
                )
                assert second_operator_message_row is not None
                second_operator_outbox = await session.scalar(
                    select(OutboxMessage).where(
                        OutboxMessage.chat_message_id
                        == second_operator_message_row.id
                    )
                )
                assert second_operator_outbox is not None
                second_operator_delivery_job = await session.scalar(
                    select(BackgroundJob).where(
                        BackgroundJob.kind == "deliver_outbox_message",
                        BackgroundJob.payload["outbox_id"].astext
                        == second_operator_outbox.id,
                    )
                )
                assert second_operator_delivery_job is not None
                second_operator_delivery_job_id = second_operator_delivery_job.id
            await run_worker(
                "outbound_delivery",
                operation_id=second_operator_delivery_job_id,
            )

            async with session_factory() as session, session.begin():
                timeout_jobs = (
                    await session.scalars(
                        select(BackgroundJob).where(
                            BackgroundJob.kind == "close_escalation_after_operator_idle"
                        )
                    )
                ).all()
                second_timeout_job = next(
                    job
                    for job in timeout_jobs
                    if job.payload.get("escalation_id") == timeout_escalation_id
                    and job.id != first_timeout_job_id
                )
                second_timeout_job_id = second_timeout_job.id
                second_timeout_job.available_at = datetime.now(UTC)
            await run_worker("inbound_dialog", operation_id=second_timeout_job_id)
            async with session_factory() as session:
                automatic_outbox = await session.scalar(
                    select(OutboxMessage).where(
                        OutboxMessage.idempotency_key
                        == f"escalation-auto-finish:{timeout_escalation_id}"
                    )
                )
                assert automatic_outbox is not None
                automatic_delivery_job = await session.scalar(
                    select(BackgroundJob).where(
                        BackgroundJob.kind == "deliver_outbox_message",
                        BackgroundJob.payload["outbox_id"].astext
                        == automatic_outbox.id,
                    )
                )
                assert automatic_delivery_job is not None
                automatic_delivery_job_id = automatic_delivery_job.id
            await run_worker(
                "outbound_delivery", operation_id=automatic_delivery_job_id
            )

            current_principal[0] = principal
            async with session_factory() as session:
                automatically_closed = await session.scalar(
                    select(Escalation).where(Escalation.id == timeout_escalation_id)
                )
                dialog = await session.scalar(
                    select(DialogSession).where(DialogSession.id == dialog_id)
                )
                automatic_message = await session.scalar(
                    select(ChatMessage).where(
                        ChatMessage.session_id == dialog_id,
                        ChatMessage.role == "system",
                        ChatMessage.content["text"].astext == "Спасибо за обращение!",
                    )
                )
                automatic_outbox = await session.scalar(
                    select(OutboxMessage).where(
                        OutboxMessage.idempotency_key
                        == f"escalation-auto-finish:{timeout_escalation_id}"
                    )
                )
                assert automatically_closed is not None
                assert automatically_closed.status == "resolved"
                assert dialog is not None and not dialog.automation_paused
                assert automatic_message is not None
                assert automatic_outbox is not None
                assert automatic_outbox.status == "delivered"
        finally:
            await engine.dispose()
            async with admin_engine.begin() as connection:
                await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await admin_engine.dispose()

    asyncio.run(run())

def test_dialog_settings_api_revision_lifecycle() -> None:
    try:
        database_url = Settings().database_url.get_secret_value()
    except ValidationError:
        pytest.skip("Configure DATABASE_URL for PostgreSQL dialog API tests")

    async def run() -> None:
        admin_engine = create_async_engine(database_url)
        schema = f"test_dialog_settings_{uuid4().hex}"
        try:
            async with admin_engine.begin() as connection:
                await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
                await connection.execute(
                    text(
                        f'CREATE TABLE "{schema}".alembic_version '
                        "(version_num VARCHAR(32) NOT NULL, "
                        "CONSTRAINT alembic_version_pkc PRIMARY KEY (version_num))"
                    )
                )

            engine = create_async_engine(
                database_url,
                connect_args={"server_settings": {"search_path": f"{schema},public"}},
            )
            try:
                async with engine.begin() as connection:
                    await connection.run_sync(_upgrade_head, schema)

                session_factory = async_sessionmaker(engine, expire_on_commit=False)
                account_id = str(uuid4())
                project_id = str(uuid4())
                user_id = str(uuid4())
                async with session_factory() as session, session.begin():
                    await session.execute(insert(Account).values(id=account_id, status="active"))
                    await session.execute(insert(User).values(id=user_id))
                    await session.execute(
                        insert(Project).values(
                            id=project_id,
                            account_id=account_id,
                            locale="en",
                            timezone="UTC",
                            settings={},
                            status="active",
                        )
                    )
                    await session.execute(
                        insert(ProjectDialogSettings).values(
                            project_id=project_id,
                            revision=1,
                            settings=deepcopy(DEFAULT_DIALOG_SETTINGS),
                        )
                    )

                principal = Principal(
                    user_id=user_id,
                    account_id=account_id,
                    role=AccountRole.ADMIN,
                    scopes=frozenset({"projects:read", "projects:write"}),
                )
                app = FastAPI()
                register_exception_handlers(app)
                app.include_router(v1_router)

                async def override_session():
                    async with session_factory() as session:
                        yield session

                app.dependency_overrides[get_session] = override_session
                app.dependency_overrides[get_current_principal] = lambda: principal

                async with AsyncClient(
                    transport=ASGITransport(app=app),
                    base_url="http://test",
                ) as client:
                    path = f"/api/v1/projects/{project_id}/dialog-settings"
                    initial = await client.get(path)
                    assert initial.status_code == 200
                    assert initial.json()["revision"] == 1
                    assert initial.headers["etag"] == '"1"'
                    assert initial.json()["settings"]["history"]["max_messages"] == 20

                    missing_if_match = await client.patch(
                        path,
                        json={"settings": initial.json()["settings"]},
                        headers={"Idempotency-Key": "settings-missing-if-match"},
                    )
                    assert missing_if_match.status_code == 428
                    assert missing_if_match.json()["error"]["code"] == "PRECONDITION_REQUIRED"

                    updated_settings = deepcopy(initial.json()["settings"])
                    updated_settings["history"]["max_messages"] = 25
                    updated = await client.patch(
                        path,
                        json={"settings": updated_settings},
                        headers={
                            "If-Match": initial.headers["etag"],
                            "Idempotency-Key": "settings-update-1",
                        },
                    )
                    assert updated.status_code == 200
                    assert updated.json()["revision"] == 2
                    assert updated.headers["etag"] == '"2"'

                    reread = await client.get(path)
                    assert reread.status_code == 200
                    assert reread.json()["revision"] == 2
                    assert reread.json()["settings"]["history"]["max_messages"] == 25

                    stale = await client.patch(
                        path,
                        json={"settings": updated_settings},
                        headers={
                            "If-Match": '"1"',
                            "Idempotency-Key": "settings-stale-update",
                        },
                    )
                    assert stale.status_code == 409
                    assert stale.json()["error"]["code"] == "SETTINGS_REVISION_CONFLICT"
            finally:
                await engine.dispose()
        finally:
            async with admin_engine.begin() as connection:
                await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await admin_engine.dispose()

    asyncio.run(run())
