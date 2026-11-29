import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from uuid import UUID

import pytest

from ai_seller_core.api.v1 import realtime
from ai_seller_core.api.v1.realtime import (
    _operator_event_key,
    _realtime_event_id,
)
from ai_seller_core.persistence.access_policy import AccountRole, Principal
from ai_seller_core.persistence.models import RealtimeTicket


def test_realtime_event_ids_accept_non_uuid_source_ids() -> None:
    event_id = _realtime_event_id("message.created", "legacy-event-id")
    assert str(UUID(event_id)) == event_id
    assert event_id != _realtime_event_id("dialog.pool_updated", "legacy-event-id")


def test_domain_event_deduplication_is_scoped_to_operator() -> None:
    event_id = "shared-dialog-event"
    first_operator = _operator_event_key(event_id, "account-id", "operator-1")
    second_operator = _operator_event_key(event_id, "account-id", "operator-2")

    assert first_operator != second_operator
    assert first_operator == _operator_event_key(event_id, "account-id", "operator-1")


def test_realtime_ticket_is_issued_hashed_and_single_use(monkeypatch) -> None:
    class TicketSession:
        def __init__(self) -> None:
            self.ticket: RealtimeTicket | None = None

        async def execute(self, _statement):
            return None

        def add(self, ticket: RealtimeTicket) -> None:
            self.ticket = ticket

        async def commit(self) -> None:
            return None

    class TicketReaderSession:
        def __init__(self, ticket: RealtimeTicket) -> None:
            self.ticket = ticket
            self.scalar_calls = 0

        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        @asynccontextmanager
        async def begin(self):
            yield

        async def scalar(self, _statement):
            self.scalar_calls += 1
            return self.ticket if self.scalar_calls == 1 else "active-membership"

    account_id = "account-id"
    user_id = "operator-id"
    session = TicketSession()

    principal = Principal(
        user_id=user_id,
        account_id=account_id,
        role=AccountRole.OPERATOR,
        scopes=frozenset({"dialogs:read"}),
    )

    def session_factory():
        assert session.ticket is not None
        return TicketReaderSession(session.ticket)

    monkeypatch.setattr(realtime, "get_session_factory", lambda: session_factory)

    async def run():
        response = await realtime.create_realtime_ticket(session, principal)
        consumed_identity = await realtime._consume_ticket(response.ticket)
        reused_identity = await realtime._consume_ticket(response.ticket)
        return response, consumed_identity, reused_identity

    response, consumed_identity, reused_identity = asyncio.run(run())

    assert session.ticket is not None
    assert response.expires_at - datetime.now(UTC) <= timedelta(seconds=60)
    assert session.ticket.token_hash == realtime._token_hash(response.ticket)
    assert response.ticket != session.ticket.token_hash
    assert consumed_identity == (account_id, user_id)
    assert reused_identity is None


def test_expired_ticket_is_rejected(monkeypatch) -> None:
    ticket = RealtimeTicket(
        account_id="account-id",
        user_id="operator-id",
        token_hash=realtime._token_hash("expired-ticket"),
        expires_at=datetime.now(UTC) - timedelta(seconds=1),
    )

    class TicketSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        @asynccontextmanager
        async def begin(self):
            yield

        async def scalar(self, _statement):
            return ticket

    monkeypatch.setattr(
        realtime,
        "get_session_factory",
        lambda: lambda: TicketSession(),
    )

    assert asyncio.run(realtime._consume_ticket("expired-ticket")) is None


@pytest.mark.parametrize(
    ("assignment_id", "expected"),
    [("dialog-id", True), (None, False)],
)
def test_active_assignment_gate(monkeypatch, assignment_id, expected) -> None:
    class AssignmentSession:
        async def __aenter__(self):
            return self

        async def __aexit__(self, *_args):
            return None

        async def scalar(self, _statement):
            return assignment_id

    monkeypatch.setattr(
        realtime,
        "get_session_factory",
        lambda: lambda: AssignmentSession(),
    )

    assert asyncio.run(realtime._has_active_assignment("account-id", "operator-id")) is expected
