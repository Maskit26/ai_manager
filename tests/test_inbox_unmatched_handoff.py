import asyncio
from contextlib import asynccontextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from ai_seller_core.dialog.runtime import DialogRuntimeResult
from ai_seller_core.jobs import inbox_handler


def test_unmatched_scenario_creates_operator_escalation() -> None:
    async def run() -> None:
        event = SimpleNamespace(
            id="event-1",
            project_id="project-1",
            channel_id="channel-1",
            normalized_event={},
            status="queued",
            correlation_id="correlation-1",
            processed_at=None,
            last_error=None,
        )
        command = inbox_handler.InboundCommand(
            project_id="project-1",
            channel_id="channel-1",
            customer_id="customer-1",
            external_chat_id="chat-1",
            text="Help",
            external_message_id=None,
        )
        context = SimpleNamespace(
            session_id="dialog-1",
            project_id="project-1",
            release_id="release-1",
            lease=object(),
        )
        release = SimpleNamespace(snapshot={})
        project = SimpleNamespace(account_id="account-1")

        first_session = SimpleNamespace(
            scalar=AsyncMock(side_effect=[event, release, False]),
            get=AsyncMock(),
        )
        second_session = SimpleNamespace(
            scalar=AsyncMock(),
            get=AsyncMock(side_effect=[event, project]),
        )

        @asynccontextmanager
        async def transaction():
            yield

        first_session.begin = transaction
        second_session.begin = transaction

        @asynccontextmanager
        async def session_context(session):
            yield session

        sessions = iter(
            [session_context(first_session), session_context(second_session)]
        )
        handoff_result = DialogRuntimeResult(
            handoff_reason="No scenario matched"
        )
        decoder = SimpleNamespace(decode=lambda _: command)
        sanitizer = SimpleNamespace(sanitize=lambda text: text)
        handler = inbox_handler.build_inbound_event_handler(
            worker_id="worker-1",
            decoder=decoder,
            sanitizer=sanitizer,
            runtime_for_project=lambda *_: object(),
            lease_seconds=30,
        )

        with (
            patch.object(
                inbox_handler,
                "SessionFactory",
                side_effect=lambda: next(sessions),
            ),
            patch.object(
                inbox_handler,
                "open_or_resume_session",
                new=AsyncMock(return_value=context),
            ),
            patch.object(
                inbox_handler,
                "get_verified_release_runtime_snapshot",
                new=AsyncMock(return_value={}),
            ),
            patch.object(
                inbox_handler,
                "_load_history",
                new=AsyncMock(return_value=()),
            ),
            patch.object(
                inbox_handler,
                "_respond_with_heartbeat",
                new=AsyncMock(return_value=handoff_result),
            ),
            patch.object(
                inbox_handler,
                "handoff_dialog_to_operator",
                new=AsyncMock(),
            ) as handoff,
            patch.object(
                inbox_handler,
                "commit_turn",
                new=AsyncMock(),
            ) as commit_turn,
        ):
            await handler(
                {"inbox_event_id": "event-1", "project_id": "project-1"}
            )

        handoff.assert_awaited_once()
        assert handoff.await_args.args[0] is second_session
        assert handoff.await_args.kwargs["account_id"] == "account-1"
        assert handoff.await_args.kwargs["session_id"] == "dialog-1"
        assert handoff.await_args.kwargs["reason"] == "No scenario matched"
        assert handoff.await_args.kwargs["correlation_id"] == "correlation-1"
        assert commit_turn.await_args.args[0] is second_session
        assert event.status == "processed"

    asyncio.run(run())
