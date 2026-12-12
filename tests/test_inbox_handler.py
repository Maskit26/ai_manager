import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from ai_seller_core.jobs import inbox_handler
from ai_seller_core.persistence.session_lease import SessionLease


class _Session:
    def __init__(self, event):
        self.event = event

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, traceback):
        return False

    @asynccontextmanager
    async def begin(self):
        yield self

    async def scalar(self, statement):
        return self.event


def _lease() -> SessionLease:
    return SessionLease(
        session_id="session-1",
        project_id="project-1",
        owner="worker-1",
        fence=1,
        lease_until=datetime.now(UTC),
    )


@pytest.mark.parametrize(
    ("latest_status", "resume_due", "expected_unpaused"),
    [
        ("missed", False, True),
        ("open", True, True),
        ("open", False, False),
        ("searching", True, True),
        ("resolved", False, False),
    ],
)
def test_unpause_if_missed(latest_status, resume_due, expected_unpaused):
    class _Result:
        def scalar_one_or_none(self):
            return "session-1" if resume_due else None

    class _Db:
        def __init__(self):
            self.updated = False

        async def scalar(self, statement):
            return latest_status

        async def execute(self, statement):
            if latest_status == "missed":
                self.updated = True
                return None
            self.updated = resume_due
            return _Result()

    async def scenario():
        db = _Db()
        unpaused = await inbox_handler._unpause_if_missed(
            db,
            SimpleNamespace(project_id="project-1", session_id="session-1"),
        )
        return db.updated, unpaused

    updated, unpaused = asyncio.run(scenario())
    assert updated is expected_unpaused
    assert unpaused is expected_unpaused


def test_join_buffered_messages_preserves_arrival_order_and_newlines():
    first = datetime(2026, 1, 1, tzinfo=UTC)
    second = first + timedelta(seconds=1)

    text = inbox_handler._join_buffered_messages(
        [
            (second, "event-2", "second"),
            (first, "event-1", "first"),
            (first, "event-0", ""),
        ]
    )

    assert text == "first\nsecond"


def test_retry_reset_releases_lease_and_restores_received_status(monkeypatch):
    event = SimpleNamespace(
        id="event-1",
        status="processing",
        processed_at=datetime.now(UTC),
        last_error=None,
    )
    session = _Session(event)
    release = AsyncMock(return_value=True)
    monkeypatch.setattr(inbox_handler, "SessionFactory", lambda: session)
    monkeypatch.setattr(inbox_handler, "release_session_lease", release)

    asyncio.run(
        inbox_handler._reset_inbox_event_for_retry(
            "event-1",
            _lease(),
            reason="processing_failed",
        )
    )

    assert event.status == "received"
    assert event.processed_at is None
    assert event.last_error == "processing_failed"
    release.assert_awaited_once()


def test_retry_reset_does_not_change_event_after_lease_was_lost(monkeypatch):
    event = SimpleNamespace(
        id="event-1",
        status="processing",
        processed_at=None,
        last_error=None,
    )
    session = _Session(event)
    monkeypatch.setattr(inbox_handler, "SessionFactory", lambda: session)
    monkeypatch.setattr(
        inbox_handler,
        "release_session_lease",
        AsyncMock(return_value=False),
    )

    asyncio.run(
        inbox_handler._reset_inbox_event_for_retry(
            "event-1",
            _lease(),
            reason="processing_failed",
        )
    )

    assert event.status == "processing"
    assert event.last_error is None


def test_load_history_rejects_non_object_content():
    class Session:
        async def scalars(self, statement):
            return SimpleNamespace(
                all=lambda: [SimpleNamespace(id="message-1", role="user", content=None)]
            )

    with pytest.raises(ValueError, match="content must be an object"):
        asyncio.run(
            inbox_handler._load_history(
                Session(),
                session_id="session-1",
                limit=10,
            )
        )


def test_load_history_rejects_missing_text_content():
    class Session:
        async def scalars(self, statement):
            return SimpleNamespace(
                all=lambda: [
                    SimpleNamespace(id="message-1", role="assistant", content={"other": "value"})
                ]
            )

    with pytest.raises(ValueError, match="must contain text content"):
        asyncio.run(
            inbox_handler._load_history(
                Session(),
                session_id="session-1",
                limit=10,
            )
        )
