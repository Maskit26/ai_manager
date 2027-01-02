import asyncio
from contextlib import asynccontextmanager
from copy import deepcopy
from types import SimpleNamespace
from unittest.mock import AsyncMock, patch

from ai_seller_core.dialog.runtime import DialogRuntimeResult
from ai_seller_core.dialog.settings import DEFAULT_DIALOG_SETTINGS
from ai_seller_core.jobs import inbox_handler


def test_unmatched_scenario_creates_operator_escalation() -> None:
    async def run() -> None:
        dialog_settings = deepcopy(DEFAULT_DIALOG_SETTINGS)
        dialog_settings["history"] = {
            "max_messages": 3,
            "max_tokens": 10000,
            "max_age_seconds": 3600,
        }
        dialog_settings["outbound_splitting"] = {
            **dialog_settings["outbound_splitting"],
            "interrupt_on_customer_message": False,
        }
        dialog_settings["inbound_buffer"] = {
            **dialog_settings["inbound_buffer"],
            "enabled": False,
        }
        dialog_settings["schedule"] = {
            **dialog_settings["schedule"],
            "enabled": False,
        }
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
        customer = SimpleNamespace(id="customer-card-1", project_id="project-1")
        dialog = SimpleNamespace(
            id="dialog-1",
            project_id="project-1",
            customer_id="customer-1",
            customer_record_id=None,
            state="active",
            reopen_count=0,
            version=1,
            release_id="release-1",
        )

        first_session = SimpleNamespace(
            scalar=AsyncMock(side_effect=[event, None, release, "RUB", False, "UTC"]),
            get=AsyncMock(return_value=dialog),
        )
        second_session = SimpleNamespace(
            scalar=AsyncMock(side_effect=[event, None, dialog, "release-1"]),
            get=AsyncMock(side_effect=[dialog, project]),
        )

        @asynccontextmanager
        async def transaction():
            yield

        first_session.begin = transaction
        second_session.begin = transaction

        @asynccontextmanager
        async def session_context(session):
            yield session

        sessions = iter([session_context(first_session), session_context(second_session)])
        handoff_result = DialogRuntimeResult(handoff_reason="No scenario matched")
        decoder = SimpleNamespace(decode=lambda _: command)
        sanitizer = SimpleNamespace(sanitize=lambda text: text)
        handler = inbox_handler.build_inbound_event_handler(
            worker_id="worker-1",
            decoder=decoder,
            sanitizer=sanitizer,
            runtime_for_project=lambda *_: object(),
            lease_seconds=30,
            history_limit=5,
        )

        with (
            # This unit isolates operator handoff. The mandatory gate has a
            # separate PostgreSQL test through the production worker/runtime.
            patch.object(inbox_handler, "_gate_customer_input", new=AsyncMock(return_value=False)),
            patch(
                "ai_seller_core.persistence.customer_service.process_buyer_lead_input",
                new=AsyncMock(return_value=None),
            ),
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
                "resolve_inbound_customer",
                new=AsyncMock(return_value=customer),
            ) as resolve_customer,
            patch.object(
                inbox_handler,
                "get_verified_release_runtime_snapshot",
                new=AsyncMock(return_value={}),
            ),
            patch.object(
                inbox_handler,
                "get_active_dialog_settings",
                new=AsyncMock(return_value=SimpleNamespace(settings=dialog_settings)),
            ) as get_dialog_settings,
            patch.object(
                inbox_handler, "_load_history", new=AsyncMock(return_value=())
            ) as load_history,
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
            await handler({"inbox_event_id": "event-1", "project_id": "project-1"})

        handoff.assert_awaited_once()
        assert handoff.await_args.args[0] is second_session
        assert handoff.await_args.kwargs["account_id"] == "account-1"
        assert handoff.await_args.kwargs["session_id"] == "dialog-1"
        assert handoff.await_args.kwargs["reason"] == "No scenario matched"
        assert handoff.await_args.kwargs["correlation_id"] == "correlation-1"
        assert commit_turn.await_args.args[0] is second_session
        get_dialog_settings.assert_awaited_once()
        assert get_dialog_settings.await_args.kwargs["project_id"] == "project-1"
        load_history.assert_awaited_once()
        assert load_history.await_args.kwargs["limit"] == 3
        assert load_history.await_args.kwargs["max_age_seconds"] == 3600
        assert event.status == "processed"
        resolve_customer.assert_awaited_once()
        assert dialog.customer_record_id == customer.id

    asyncio.run(run())
