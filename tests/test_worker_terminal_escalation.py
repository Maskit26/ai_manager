import asyncio
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock, patch

import pytest

from ai_seller_core.dialog.settings import DEFAULT_DIALOG_SETTINGS
from ai_seller_core.jobs.worker import Worker


@pytest.mark.parametrize("attempts,retryable", [(8, True), (1, False)])
def test_dead_lettered_inbound_event_is_failed_and_escalated(attempts, retryable) -> None:
    asyncio.run(_assert_dead_lettered_inbound_event_is_failed_and_escalated(attempts, retryable))


async def _assert_dead_lettered_inbound_event_is_failed_and_escalated(attempts, retryable) -> None:
    job = SimpleNamespace(
        id="job-1",
        project_id="project-1",
        kind="process_inbound_event",
        payload={"inbox_event_id": "event-1"},
        lease_owner="worker-1",
        lease_until=None,
        status="processing",
        attempts=attempts,
        max_attempts=8,
        last_error=None,
    )
    event = SimpleNamespace(
        id="event-1",
        project_id="project-1",
        session_id="dialog-1",
        status="received",
        processed_at=None,
        last_error=None,
        correlation_id="correlation-1",
    )
    dialog = SimpleNamespace(
        id="dialog-1",
        project_id="project-1",
        release_id="release-1",
        state="active",
    )
    project = SimpleNamespace(account_id="account-1")
    release = SimpleNamespace(snapshot={})
    session = MagicMock()
    session.scalar = AsyncMock(
        side_effect=[
            job,
            event,
            dialog,
            None,
            release,
            SimpleNamespace(settings=DEFAULT_DIALOG_SETTINGS),
        ]
    )
    session.get = AsyncMock(return_value=project)
    transaction = MagicMock()
    transaction.__aenter__ = AsyncMock(return_value=None)
    transaction.__aexit__ = AsyncMock(return_value=None)
    session.begin.return_value = transaction
    session_context = MagicMock()
    session_context.__aenter__ = AsyncMock(return_value=session)
    session_context.__aexit__ = AsyncMock(return_value=None)
    session_factory = MagicMock(return_value=session_context)
    worker = Worker(
        queue="inbound_dialog",
        handlers={},
        worker_id="worker-1",
        settings=SimpleNamespace(),
        session_factory=session_factory,
    )

    with patch(
        "ai_seller_core.jobs.worker.handoff_dialog_to_operator",
        new_callable=AsyncMock,
    ) as handoff:
        await worker._fail("job-1", "runtime failed", retryable=retryable)

    assert job.status == "dead_letter"
    assert event.status == "failed"
    assert event.last_error == "runtime failed"
    handoff.assert_awaited_once()
    assert handoff.await_args.kwargs["session_id"] == "dialog-1"
    assert handoff.await_args.kwargs["reason"] == "inbound_processing_failed"
