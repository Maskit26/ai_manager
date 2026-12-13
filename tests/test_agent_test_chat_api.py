import asyncio
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from types import SimpleNamespace
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError
from sqlalchemy import func, insert, select, text, update
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.api.auth import get_current_principal
from ai_seller_core.api.error_handlers import register_exception_handlers
from ai_seller_core.api.v1 import realtime as realtime_api
from ai_seller_core.api.v1.realtime import RealtimeHub, RealtimePoller
from ai_seller_core.api.v1.router import router as v1_router
from ai_seller_core.core.config import Settings
from ai_seller_core.dialog.runtime import LLMUsage
from ai_seller_core.dialog.scenario_runtime import ScenarioRuntime
from ai_seller_core.jobs.development_handlers import build_development_handlers
from ai_seller_core.jobs.worker import Worker
from ai_seller_core.persistence.access_policy import AccountRole, Principal
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.models import (
    Account,
    AccountMembership,
    Agent,
    AgentDraft,
    AgentTestChatEvent,
    AgentTestMessage,
    BackgroundJob,
    ChatMessage,
    DialogSession,
    OutboxMessage,
    Project,
    User,
)


class _MemoryWebSocket:
    def __init__(self) -> None:
        self.messages: list[dict[str, object]] = []

    async def send_json(self, message: dict[str, object]) -> None:
        self.messages.append(message)


ROOT = Path(__file__).resolve().parents[1]


def _upgrade_head(sync_connection) -> None:
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "migrations"))
    config.attributes["connection"] = sync_connection
    command.upgrade(config, "head")


def _scenario(message: str, reply: str, priority: int) -> dict[str, object]:
    return {
        "id": f"scenario-{priority}",
        "group_id": "default",
        "enabled": True,
        "priority": priority,
        "entry_node_id": "trigger",
        "nodes": [
            {"id": "trigger", "type": "trigger", "event": "message.received"},
            {
                "id": "condition",
                "type": "condition",
                "match_mode": "all",
                "conditions": [
                    {
                        "field": "event.text",
                        "operator": "text_match",
                        "match_type": "exact",
                        "value": [message],
                    }
                ],
            },
            {
                "id": "reply",
                "type": "action",
                "action": "send_message",
                "text_variants": [reply],
            },
            {"id": "end", "type": "end"},
        ],
        "edges": [
            {"source": "trigger", "target": "condition"},
            {"source": "condition", "target": "reply", "branch": "true"},
            {"source": "condition", "target": "end", "branch": "false"},
            {"source": "reply", "target": "end"},
        ],
    }


class _NoCallChannelSender:
    async def send(self, **_kwargs) -> str:
        raise AssertionError("isolated test-chat jobs must not send through MAX")


def test_isolated_test_chat_send_edit_and_history(monkeypatch) -> None:
    try:
        database_url = Settings().database_url.get_secret_value()
    except ValidationError:
        pytest.skip("Configure DATABASE_URL for PostgreSQL test-chat API tests")

    async def run() -> None:
        admin_engine = create_async_engine(database_url)
        schema = f"test_agent_test_chat_{uuid4().hex}"
        async with admin_engine.begin() as connection:
            await connection.execute(text(f'CREATE SCHEMA "{schema}"'))

        engine = create_async_engine(
            database_url,
            connect_args={"server_settings": {"search_path": schema}},
        )
        try:
            async with engine.begin() as connection:
                await connection.run_sync(_upgrade_head)

            session_factory = async_sessionmaker(engine, expire_on_commit=False)
            account_id = str(uuid4())
            project_id = str(uuid4())
            user_id = str(uuid4())
            agent_id = str(uuid4())
            async with session_factory() as session, session.begin():
                await session.execute(insert(Account).values(id=account_id, status="active"))
                await session.execute(insert(User).values(id=user_id))
                await session.execute(
                    insert(AccountMembership).values(
                        id=str(uuid4()),
                        account_id=account_id,
                        user_id=user_id,
                        role="admin",
                        status="active",
                    )
                )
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
                    insert(Agent).values(
                        id=agent_id,
                        project_id=project_id,
                        status="draft",
                    )
                )
                session.add(
                    AgentDraft(
                        project_id=project_id,
                        agent_id=agent_id,
                        revision=7,
                        config={
                            "response_settings": {
                                "unmatched_action": "handoff_to_operator",
                            },
                            "scenario_graph": {
                                "schema_version": 1,
                                "groups": [{"id": "default", "name": "Default"}],
                                "scenarios": [
                                    _scenario("first question", "first answer", 3),
                                    _scenario("original question", "original answer", 2),
                                    _scenario("edited question", "edited answer", 1),
                                ],
                            },
                        },
                    )
                )

            principal = Principal(
                user_id=user_id,
                account_id=account_id,
                role=AccountRole.ADMIN,
                scopes=frozenset({"agents:read", "agents:write", "dialogs:read"}),
            )
            app = FastAPI()
            register_exception_handlers(app)
            app.include_router(v1_router)

            async def override_session():
                async with session_factory() as session:
                    yield session

            app.dependency_overrides[get_session] = override_session
            app.dependency_overrides[get_current_principal] = lambda: principal
            hub = RealtimeHub()
            websocket = _MemoryWebSocket()
            await hub.connect(str(account_id), str(user_id), websocket)
            realtime_poller = RealtimePoller(
                hub,
                session_factory,
                interval_seconds=0.01,
            )
            initial_event_cursor = datetime.now(UTC) - timedelta(days=1)
            realtime_poller._event_cursor = initial_event_cursor
            realtime_poller._outbox_cursor = initial_event_cursor
            realtime_poller._test_chat_cursor = initial_event_cursor

            handlers = build_development_handlers(
                worker_id="test-chat-worker",
                lease_seconds=10,
                session_factory=session_factory,
                outbox_sender=_NoCallChannelSender(),
            )
            assert "process_agent_test_chat_message" in handlers
            captured_history: list[tuple[dict[str, object], ...]] = []
            original_respond = ScenarioRuntime.respond

            async def record_history(runtime, message):
                captured_history.append(message.history)
                result = await original_respond(runtime, message)
                return replace(
                    result,
                    llm_usage=LLMUsage(
                        input_tokens=8,
                        output_tokens=3,
                        dancoin_cost=Decimal("0.02"),
                    ),
                )

            monkeypatch.setattr(ScenarioRuntime, "respond", record_history)

            async def run_worker() -> None:
                worker = Worker(
                    queue="inbound_dialog",
                    handlers=handlers,
                    worker_id="test-chat-worker",
                    settings=SimpleNamespace(
                        job_poll_interval_seconds=0.01,
                        job_lease_seconds=10,
                    ),
                    session_factory=session_factory,
                )
                stop_event = asyncio.Event()
                worker_task = asyncio.create_task(worker.run(stop_event))
                try:
                    for _ in range(500):
                        async with session_factory() as session:
                            states = (
                                await session.scalars(
                                    select(BackgroundJob.status).where(
                                        BackgroundJob.queue == "inbound_dialog"
                                    )
                                )
                            ).all()
                        if "dead_letter" in states:
                            raise AssertionError("test-chat worker dead-lettered a job")
                        if states and all(state == "completed" for state in states):
                            return
                        await asyncio.sleep(0.01)
                    raise AssertionError("test-chat worker did not finish in time")
                finally:
                    stop_event.set()
                    await worker_task

            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as client:
                prefix = f"/api/v1/projects/{project_id}/agent/test-sessions"
                ticket = await client.post("/api/v1/realtime/tickets")
                assert ticket.status_code == 201
                monkeypatch.setattr(
                    realtime_api,
                    "get_session_factory",
                    lambda: session_factory,
                )
                identity = await realtime_api._consume_ticket(
                    ticket.json()["ticket"]
                )
                assert identity == (str(account_id), str(user_id))
                assert await realtime_api._has_realtime_access(*identity)

                created = await client.post(
                    prefix,
                    headers={"Idempotency-Key": "create-test-chat"},
                )
                assert created.status_code == 201
                test_session_id = created.json()["test_session_id"]
                current = await client.get(f"{prefix}/current")
                assert current.status_code == 200
                assert current.json()["test_session_id"] == test_session_id

                first = await client.post(
                    f"{prefix}/{test_session_id}/messages",
                    json={"content": "stale first question"},
                    headers={"Idempotency-Key": "send-first"},
                )
                assert first.status_code == 202
                overlapping = await client.post(
                    f"{prefix}/{test_session_id}/messages",
                    json={"content": "original question"},
                    headers={"Idempotency-Key": "send-too-soon"},
                )
                assert overlapping.status_code == 409
                assert overlapping.json()["error"]["code"] == (
                    "test_chat_operation_pending"
                )
                replace_pending = await client.patch(
                    f"{prefix}/{test_session_id}/messages/{first.json()['message_id']}",
                    json={"content": "first question"},
                    headers={"Idempotency-Key": "edit-pending-first"},
                )
                assert replace_pending.status_code == 202
                await run_worker()
                second = await client.post(
                    f"{prefix}/{test_session_id}/messages",
                    json={"content": "original question"},
                    headers={"Idempotency-Key": "send-second"},
                )
                assert second.status_code == 202
                await run_worker()

                before_edit = await client.get(
                    f"{prefix}/{test_session_id}/messages"
                )
                before_items = before_edit.json()["items"]
                original_user_id = next(
                    item["message_id"]
                    for item in reversed(before_items)
                    if item["role"] == "user"
                )
                edited = await client.patch(
                    f"{prefix}/{test_session_id}/messages/{original_user_id}",
                    json={"content": "edited question"},
                    headers={"Idempotency-Key": "edit-second"},
                )
                assert edited.status_code == 202
                await run_worker()

                transcript = await client.get(
                    f"{prefix}/{test_session_id}/messages"
                )
                items = transcript.json()["items"]
                assert [(item["role"], item["content"]) for item in items] == [
                    ("user", "first question"),
                    ("assistant", "first answer"),
                    ("user", "edited question"),
                    ("assistant", "edited answer"),
                ]
                assert items[0]["input_tokens"] is None
                assert items[-1]["input_tokens"] == 8
                assert items[-1]["output_tokens"] == 3
                assert items[-1]["dancoin_cost"] == "0.02"
                assert items[-1]["draft_revision"] == 7
                assert captured_history[-1] == (
                    {"role": "user", "content": "first question"},
                    {"role": "assistant", "content": "first answer"},
                )

                unmatched = await client.post(
                    f"{prefix}/{test_session_id}/messages",
                    json={"content": "unmatched question"},
                    headers={"Idempotency-Key": "send-unmatched"},
                )
                assert unmatched.status_code == 202
                await run_worker()
                transcript = await client.get(
                    f"{prefix}/{test_session_id}/messages"
                )
                items = transcript.json()["items"]
                assert items[-1]["role"] == "assistant"
                assert items[-1]["content"] == ""
                assert items[-1]["handoff_preview"] == {
                    "reason": "unmatched_scenario"
                }

                earlier_edit = await client.patch(
                    f"{prefix}/{test_session_id}/messages/{items[0]['message_id']}",
                    json={"content": "not editable"},
                    headers={"Idempotency-Key": "edit-earlier"},
                )
                assert earlier_edit.status_code == 409
                assert earlier_edit.json()["error"]["code"] == (
                    "test_message_not_editable"
                )

                stale_draft_message = await client.post(
                    f"{prefix}/{test_session_id}/messages",
                    json={"content": "first question"},
                    headers={"Idempotency-Key": "send-stale-draft"},
                )
                assert stale_draft_message.status_code == 202
                async with session_factory() as session, session.begin():
                    await session.execute(
                        update(AgentDraft)
                        .where(AgentDraft.project_id == project_id)
                        .values(revision=8)
                    )
                await run_worker()
                transcript = await client.get(
                    f"{prefix}/{test_session_id}/messages"
                )
                assert transcript.json()["items"][-1]["status"] == "failed"
                assert transcript.json()["items"][-1]["failure_code"] == (
                    "draft_revision_changed"
                )

                current_draft_message = await client.post(
                    f"{prefix}/{test_session_id}/messages",
                    json={"content": "second question"},
                    headers={"Idempotency-Key": "send-current-draft"},
                )
                assert current_draft_message.status_code == 202
                await run_worker()
                transcript = await client.get(
                    f"{prefix}/{test_session_id}/messages"
                )
                assert transcript.json()["items"][-1]["role"] == "assistant"
                assert transcript.json()["items"][-1]["status"] == "succeeded"
                assert transcript.json()["items"][-1]["draft_revision"] == 8

                await realtime_poller.poll_once()

                pause = await client.post(
                    f"{prefix}/{test_session_id}/pause",
                    headers={"Idempotency-Key": "pause-test-chat"},
                )
                assert pause.status_code == 202
                pause_replay = await client.post(
                    f"{prefix}/{test_session_id}/pause",
                    headers={"Idempotency-Key": "pause-test-chat"},
                )
                assert pause_replay.status_code == 202
                assert (
                    pause_replay.json()["operation_id"]
                    == pause.json()["operation_id"]
                )
                paused_send = await client.post(
                    f"{prefix}/{test_session_id}/messages",
                    json={"content": "blocked while paused"},
                    headers={"Idempotency-Key": "send-while-paused"},
                )
                assert paused_send.status_code == 409
                assert paused_send.json()["error"]["code"] == "test_session_paused"
                await run_worker()
                paused_state = await client.get(
                    f"{prefix}/{test_session_id}"
                )
                assert paused_state.json()["is_paused"] is True
                pause_operation = await client.get(
                    f"/api/v1/operations/{pause.json()['operation_id']}"
                )
                assert pause_operation.status_code == 200
                assert pause_operation.json()["status"] == "succeeded"

                resume = await client.post(
                    f"{prefix}/{test_session_id}/resume",
                    headers={"Idempotency-Key": "resume-test-chat"},
                )
                assert resume.status_code == 202
                await run_worker()
                resumed_state = await client.get(
                    f"{prefix}/{test_session_id}"
                )
                assert resumed_state.json()["is_paused"] is False
                resume_operation = await client.get(
                    f"/api/v1/operations/{resume.json()['operation_id']}"
                )
                assert resume_operation.json()["status"] == "succeeded"

                pending_send = await client.post(
                    f"{prefix}/{test_session_id}/messages",
                    json={"content": "removed by new chat"},
                    headers={"Idempotency-Key": "send-before-restart"},
                )
                assert pending_send.status_code == 202
                old_run_id = resumed_state.json()["current_run_id"]
                restart = await client.post(
                    f"{prefix}/{test_session_id}/restart",
                    headers={"Idempotency-Key": "restart-test-chat"},
                )
                assert restart.status_code == 202
                blocked_during_restart = await client.post(
                    f"{prefix}/{test_session_id}/messages",
                    json={"content": "blocked during restart"},
                    headers={"Idempotency-Key": "send-during-restart"},
                )
                assert blocked_during_restart.status_code == 409
                assert blocked_during_restart.json()["error"]["code"] == (
                    "test_chat_operation_pending"
                )
                await run_worker()
                new_chat = await client.get(
                    f"{prefix}/{test_session_id}/messages"
                )
                assert new_chat.json()["items"] == []
                new_state = await client.get(f"{prefix}/{test_session_id}")
                assert new_state.json()["current_run_id"] != old_run_id
                restart_operation = await client.get(
                    f"/api/v1/operations/{restart.json()['operation_id']}"
                )
                assert restart_operation.json()["status"] == "succeeded"

                await realtime_poller.poll_once()
                event_types = {event["type"] for event in websocket.messages}
                assert "test.session.updated" in event_types
                assert "test.message.created" in event_types
                assert "test.operation.updated" in event_types
                assert not any(
                    event.get("data", {}).get("message", {}).get("content")
                    == "removed by new chat"
                    for event in websocket.messages
                )

            async with session_factory() as session:
                assert await session.scalar(
                    select(func.count()).select_from(DialogSession)
                ) == 0
                assert await session.scalar(
                    select(func.count()).select_from(ChatMessage)
                ) == 0
                assert await session.scalar(
                    select(func.count()).select_from(OutboxMessage)
                ) == 0
                assert await session.scalar(
                    text("SELECT count(*) FROM escalations")
                ) == 0
                job_payloads = (
                    await session.scalars(
                        select(BackgroundJob.payload).where(
                            BackgroundJob.kind
                            == "process_agent_test_chat_message"
                        )
                    )
                ).all()
                assert len(job_payloads) == 8
                assert all(
                    set(payload)
                    == {
                        "test_session_id",
                        "message_id",
                        "run_id",
                        "draft_revision",
                        "project_id",
                    }
                    for payload in job_payloads
                )
                assert all(
                    "first question" not in str(payload)
                    and "second question" not in str(payload)
                    and "original question" not in str(payload)
                    and                     "edited question" not in str(payload)
                    and "unmatched question" not in str(payload)
                    and "stale first question" not in str(payload)
                    and "removed by new chat" not in str(payload)
                    for payload in job_payloads
                )
                assert (
                    await session.scalar(
                        select(func.count()).select_from(AgentTestMessage)
                    )
                    == 0
                )
                assert (
                    await session.scalar(
                        select(func.count()).select_from(AgentTestChatEvent)
                    )
                    > 0
                )
        finally:
            await engine.dispose()
            async with admin_engine.begin() as connection:
                await connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
            await admin_engine.dispose()

    asyncio.run(run())


def test_test_chat_edit_history_excludes_replaced_turn(monkeypatch) -> None:
    try:
        database_url = Settings().database_url.get_secret_value()
    except ValidationError:
        pytest.skip("Configure DATABASE_URL for PostgreSQL test-chat API tests")

    async def run() -> None:
        admin_engine = create_async_engine(database_url)
        schema = f"test_agent_chat_edit_history_{uuid4().hex}"
        schema_created = False
        engine = None
        try:
            async with admin_engine.begin() as connection:
                await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
            schema_created = True

            engine = create_async_engine(
                database_url,
                connect_args={"server_settings": {"search_path": schema}},
            )
            async with engine.begin() as connection:
                await connection.run_sync(_upgrade_head)

            session_factory = async_sessionmaker(engine, expire_on_commit=False)
            account_id = str(uuid4())
            project_id = str(uuid4())
            user_id = str(uuid4())
            agent_id = str(uuid4())
            async with session_factory() as session, session.begin():
                await session.execute(
                    insert(Account).values(id=account_id, status="active")
                )
                await session.execute(insert(User).values(id=user_id))
                await session.execute(
                    insert(AccountMembership).values(
                        id=str(uuid4()),
                        account_id=account_id,
                        user_id=user_id,
                        role="admin",
                        status="active",
                    )
                )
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
                    insert(Agent).values(
                        id=agent_id,
                        project_id=project_id,
                        status="draft",
                    )
                )
                session.add(
                    AgentDraft(
                        project_id=project_id,
                        agent_id=agent_id,
                        revision=1,
                        config={
                            "response_settings": {
                                "unmatched_action": "handoff_to_operator",
                            },
                            "scenario_graph": {
                                "schema_version": 1,
                                "groups": [{"id": "default", "name": "Default"}],
                                "scenarios": [
                                    _scenario("first question", "first answer", 2),
                                    _scenario("second question", "second answer", 1),
                                    _scenario(
                                        "edited second question",
                                        "edited answer",
                                        3,
                                    ),
                                ],
                            },
                        },
                    )
                )

            principal = Principal(
                user_id=user_id,
                account_id=account_id,
                role=AccountRole.ADMIN,
                scopes=frozenset({"agents:read", "agents:write", "dialogs:read"}),
            )
            app = FastAPI()
            register_exception_handlers(app)
            app.include_router(v1_router)

            async def override_session():
                async with session_factory() as session:
                    yield session

            app.dependency_overrides[get_session] = override_session
            app.dependency_overrides[get_current_principal] = lambda: principal

            hub = RealtimeHub()
            await hub.connect(
                str(account_id),
                str(user_id),
                _MemoryWebSocket(),
            )
            realtime_poller = RealtimePoller(
                hub,
                session_factory,
                interval_seconds=0.01,
            )
            initial_event_cursor = datetime.now(UTC) - timedelta(days=1)
            realtime_poller._event_cursor = initial_event_cursor
            realtime_poller._outbox_cursor = initial_event_cursor
            realtime_poller._test_chat_cursor = initial_event_cursor

            handlers = build_development_handlers(
                worker_id="test-chat-worker",
                lease_seconds=10,
                session_factory=session_factory,
                outbox_sender=_NoCallChannelSender(),
            )
            captured_history: list[tuple[dict[str, object], ...]] = []
            original_respond = ScenarioRuntime.respond

            async def record_history(runtime, message):
                captured_history.append(message.history)
                result = await original_respond(runtime, message)
                return replace(
                    result,
                    llm_usage=LLMUsage(
                        input_tokens=8,
                        output_tokens=3,
                        dancoin_cost=Decimal("0.02"),
                    ),
                )

            monkeypatch.setattr(ScenarioRuntime, "respond", record_history)

            async def run_worker() -> None:
                worker = Worker(
                    queue="inbound_dialog",
                    handlers=handlers,
                    worker_id="test-chat-worker",
                    settings=SimpleNamespace(
                        job_poll_interval_seconds=0.01,
                        job_lease_seconds=10,
                    ),
                    session_factory=session_factory,
                )
                stop_event = asyncio.Event()
                worker_task = asyncio.create_task(worker.run(stop_event))
                try:
                    for _ in range(500):
                        async with session_factory() as session:
                            states = (
                                await session.scalars(
                                    select(BackgroundJob.status).where(
                                        BackgroundJob.queue == "inbound_dialog"
                                    )
                                )
                            ).all()
                        if "dead_letter" in states:
                            raise AssertionError(
                                "test-chat worker dead-lettered a job"
                            )
                        if states and all(state == "completed" for state in states):
                            return
                        await asyncio.sleep(0.01)
                    raise AssertionError("test-chat worker did not finish in time")
                finally:
                    stop_event.set()
                    await worker_task

            async with AsyncClient(
                transport=ASGITransport(app=app),
                base_url="http://test",
            ) as client:
                prefix = f"/api/v1/projects/{project_id}/agent/test-sessions"
                ticket = await client.post("/api/v1/realtime/tickets")
                assert ticket.status_code == 201
                monkeypatch.setattr(
                    realtime_api,
                    "get_session_factory",
                    lambda: session_factory,
                )
                identity = await realtime_api._consume_ticket(ticket.json()["ticket"])
                assert identity == (str(account_id), str(user_id))
                assert await realtime_api._has_realtime_access(*identity)

                created = await client.post(
                    prefix,
                    headers={"Idempotency-Key": "create-edit-history-test-chat"},
                )
                assert created.status_code == 201
                test_session_id = created.json()["test_session_id"]

                first = await client.post(
                    f"{prefix}/{test_session_id}/messages",
                    json={"content": "first question"},
                    headers={"Idempotency-Key": "edit-history-send-first"},
                )
                assert first.status_code == 202
                await run_worker()

                second = await client.post(
                    f"{prefix}/{test_session_id}/messages",
                    json={"content": "second question"},
                    headers={"Idempotency-Key": "edit-history-send-second"},
                )
                assert second.status_code == 202
                await run_worker()

                transcript = await client.get(
                    f"{prefix}/{test_session_id}/messages"
                )
                items = transcript.json()["items"]
                assert [
                    (item["role"], item["content"])
                    for item in items
                ] == [
                    ("user", "first question"),
                    ("assistant", "first answer"),
                    ("user", "second question"),
                    ("assistant", "second answer"),
                ]

                last_user_id = next(
                    item["message_id"]
                    for item in reversed(items)
                    if item["role"] == "user"
                )
                edited = await client.patch(
                    f"{prefix}/{test_session_id}/messages/{last_user_id}",
                    json={"content": "edited second question"},
                    headers={"Idempotency-Key": "edit-history-edit-second"},
                )
                assert edited.status_code == 202
                await run_worker()

                assert captured_history[-1] == (
                    {"role": "user", "content": "first question"},
                    {"role": "assistant", "content": "first answer"},
                )

                transcript = await client.get(
                    f"{prefix}/{test_session_id}/messages"
                )
                items = transcript.json()["items"]
                assert [
                    (item["role"], item["content"])
                    for item in items
                ] == [
                    ("user", "first question"),
                    ("assistant", "first answer"),
                    ("user", "edited second question"),
                    ("assistant", "edited answer"),
                ]
        finally:
            try:
                if engine is not None:
                    await engine.dispose()
            finally:
                try:
                    if schema_created:
                        cleanup_engine = create_async_engine(
                            database_url,
                            pool_size=1,
                            max_overflow=0,
                        )
                        try:
                            async with cleanup_engine.begin() as connection:
                                await connection.execute(
                                    text(f'DROP SCHEMA "{schema}" CASCADE')
                                )
                        finally:
                            await cleanup_engine.dispose()
                finally:
                    await admin_engine.dispose()

    asyncio.run(run())
