import asyncio
import hashlib
import logging
import secrets
from collections import defaultdict
from collections.abc import Hashable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import NAMESPACE_URL, uuid5

from fastapi import APIRouter, HTTPException, WebSocket, WebSocketDisconnect
from pydantic import BaseModel
from sqlalchemy import and_, func, or_, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ai_seller_core.api.dependencies import DatabaseSession, DialogReader
from ai_seller_core.api.v1.schemas import COMMON_ERROR_RESPONSES
from ai_seller_core.persistence.access_policy import AccountRole
from ai_seller_core.persistence.base import get_session_factory
from ai_seller_core.persistence.models import (
    AccountMembership,
    AgentTestChatEvent,
    AgentTestMessage,
    AgentTestSession,
    BackgroundJob,
    ChatMessage,
    DialogOperatorAssignment,
    DomainEvent,
    OutboxMessage,
    Project,
    ProjectOperator,
    RealtimeTicket,
)

logger = logging.getLogger(__name__)
router = APIRouter(tags=["realtime"], responses=COMMON_ERROR_RESPONSES)

TICKET_TTL = timedelta(seconds=60)
HEARTBEAT_INTERVAL_SECONDS = 30
EVENT_OVERLAP_SECONDS = 5
EVENT_DEDUPE_SECONDS = 60
PREVIEW_MAX_LENGTH = 160


class RealtimeTicketResponse(BaseModel):
    ticket: str
    expires_at: datetime


def _token_hash(token: str) -> str:
    return hashlib.sha256(token.encode("utf-8")).hexdigest()


@router.post(
    "/realtime/tickets",
    summary="Создать одноразовый билет для WebSocket-подключения",
    response_model=RealtimeTicketResponse,
    status_code=201,
    description=(
        "Выдаёт одноразовый ticket для WebSocket-подключения на 60 секунд. "
        "Вход: Bearer JWT с правом чтения диалогов; тело и query-параметры не требуются. "
        "Операторы с активным назначением и владельцы/администраторы аккаунта могут подключаться. "
        "Ответ 201: `ticket` и время его истечения `expires_at`; в БД хранится только хэш ticket."
    ),
)
async def create_realtime_ticket(
    session: DatabaseSession,
    principal: DialogReader,
) -> RealtimeTicketResponse:
    if principal.role not in {
        AccountRole.OPERATOR,
        AccountRole.OWNER,
        AccountRole.ADMIN,
    }:
        raise HTTPException(
            status_code=403,
            detail="Realtime tickets are not available to this role",
        )

    now = datetime.now(UTC)
    token = secrets.token_urlsafe(32)
    expires_at = now + TICKET_TTL
    await session.execute(
        RealtimeTicket.__table__.delete().where(
            or_(
                RealtimeTicket.expires_at <= now,
                RealtimeTicket.used_at.is_not(None),
            )
        )
    )
    session.add(
        RealtimeTicket(
            account_id=principal.account_id,
            user_id=principal.user_id,
            token_hash=_token_hash(token),
            expires_at=expires_at,
        )
    )
    await session.commit()
    return RealtimeTicketResponse(ticket=token, expires_at=expires_at)


@dataclass(eq=False)
class RealtimeConnection:
    websocket: WebSocket
    connected_at: datetime = field(default_factory=lambda: datetime.now(UTC))
    send_lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def send_json(self, message: dict[str, Any]) -> None:
        async with self.send_lock:
            await self.websocket.send_json(message)


class RealtimeHub:
    def __init__(self) -> None:
        self._connections: dict[tuple[str, str], set[RealtimeConnection]] = defaultdict(set)
        self._lock = asyncio.Lock()

    async def connect(
        self,
        account_id: str,
        user_id: str,
        websocket: WebSocket,
    ) -> RealtimeConnection:
        connection = RealtimeConnection(websocket)
        async with self._lock:
            self._connections[(account_id, user_id)].add(connection)
        return connection

    async def disconnect(
        self,
        account_id: str,
        user_id: str,
        connection: RealtimeConnection,
    ) -> None:
        async with self._lock:
            key = (account_id, user_id)
            connections = self._connections.get(key)
            if connections is None:
                return
            connections.discard(connection)
            if not connections:
                self._connections.pop(key, None)

    async def publish(
        self,
        *,
        account_id: str,
        user_id: str,
        message: dict[str, Any],
        occurred_at: datetime,
    ) -> None:
        async with self._lock:
            connections = tuple(self._connections.get((account_id, user_id), ()))
        for connection in connections:
            if occurred_at < connection.connected_at:
                continue
            try:
                await connection.send_json(message)
            except (RuntimeError, WebSocketDisconnect):
                await self.disconnect(account_id, user_id, connection)


async def _consume_ticket(token: str) -> tuple[str, str] | None:
    if not token or len(token) > 128:
        return None

    now = datetime.now(UTC)
    async with get_session_factory()() as session:
        async with session.begin():
            ticket = await session.scalar(
                select(RealtimeTicket)
                .where(RealtimeTicket.token_hash == _token_hash(token))
                .with_for_update()
            )
            if ticket is None or ticket.used_at is not None or ticket.expires_at <= now:
                return None

            membership = await session.scalar(
                select(AccountMembership.id).where(
                    AccountMembership.account_id == ticket.account_id,
                    AccountMembership.user_id == ticket.user_id,
                    AccountMembership.role.in_(
                        (
                            AccountRole.OPERATOR.value,
                            AccountRole.OWNER.value,
                            AccountRole.ADMIN.value,
                        )
                    ),
                    AccountMembership.status == "active",
                )
            )
            if membership is None:
                return None

            ticket.used_at = now
            return ticket.account_id, ticket.user_id


def _operator_assignments(account_id: str):
    return (
        select(
            DialogOperatorAssignment.session_id,
            DialogOperatorAssignment.project_id,
            AccountMembership.user_id,
        )
        .join(
            AccountMembership,
            and_(
                AccountMembership.id == DialogOperatorAssignment.membership_id,
                AccountMembership.account_id == DialogOperatorAssignment.account_id,
            ),
        )
        .join(
            ProjectOperator,
            and_(
                ProjectOperator.membership_id == AccountMembership.id,
                ProjectOperator.project_id == DialogOperatorAssignment.project_id,
                ProjectOperator.account_id == DialogOperatorAssignment.account_id,
            ),
        )
        .where(
            DialogOperatorAssignment.account_id == account_id,
            AccountMembership.role == AccountRole.OPERATOR.value,
            AccountMembership.status == "active",
            ProjectOperator.status == "active",
        )
    )


async def _has_active_assignment(account_id: str, user_id: str) -> bool:
    async with get_session_factory()() as session:
        assignment = await session.scalar(
            _operator_assignments(account_id).where(AccountMembership.user_id == user_id).limit(1)
        )
    return assignment is not None


async def _has_realtime_access(account_id: str, user_id: str) -> bool:
    async with get_session_factory()() as session:
        role = await session.scalar(
            select(AccountMembership.role).where(
                AccountMembership.account_id == account_id,
                AccountMembership.user_id == user_id,
                AccountMembership.status == "active",
            )
        )
    if role in {AccountRole.OWNER.value, AccountRole.ADMIN.value}:
        return True
    return role == AccountRole.OPERATOR.value and await _has_active_assignment(
        account_id,
        user_id,
    )


def _realtime_event_id(event_type: str, source_id: str) -> str:
    return str(uuid5(NAMESPACE_URL, f"ai-manager:realtime:{event_type}:{source_id}"))


def _operator_event_key(
    event_id: str,
    account_id: str,
    user_id: str,
) -> tuple[str, str, str]:
    return event_id, account_id, user_id


def _message_ids(event: DomainEvent) -> list[str]:
    if event.event_type == "dialog.turn_committed":
        payload = event.payload
        message_ids = []
        inbound_message_id = payload.get("inbound_message_id")
        if isinstance(inbound_message_id, str):
            message_ids.append(inbound_message_id)
        outbound_message_ids = payload.get("outbound_message_ids", [])
        if isinstance(outbound_message_ids, list):
            message_ids.extend(
                message_id for message_id in outbound_message_ids if isinstance(message_id, str)
            )
        return message_ids
    if event.event_type == "dialog.internal_message_committed":
        message_id = event.payload.get("message_id")
        return [message_id] if isinstance(message_id, str) else []
    return []


class RealtimePoller:
    def __init__(
        self,
        hub: RealtimeHub,
        session_factory: async_sessionmaker[AsyncSession],
        *,
        interval_seconds: float,
    ) -> None:
        self._hub = hub
        self._session_factory = session_factory
        self._interval_seconds = interval_seconds
        self._event_cursor: datetime | None = None
        self._outbox_cursor: datetime | None = None
        self._test_chat_cursor: datetime | None = None
        self._seen_events: dict[tuple[str, str, str], datetime] = {}
        self._seen_outbox_updates: dict[str, datetime] = {}
        self._seen_test_chat_events: dict[tuple[str, str, str], datetime] = {}

    async def run(self) -> None:
        while True:
            try:
                async with self._session_factory() as session:
                    db_now = await session.scalar(select(func.now()))
            except SQLAlchemyError:
                logger.exception("Could not initialize realtime poller cursor")
                await asyncio.sleep(self._interval_seconds)
                continue
            if db_now is not None:
                break
            raise RuntimeError("Could not initialize realtime poller cursor")
        initial_cursor = db_now - timedelta(seconds=EVENT_OVERLAP_SECONDS)
        self._event_cursor = initial_cursor
        self._outbox_cursor = initial_cursor
        self._test_chat_cursor = initial_cursor

        while True:
            try:
                await self.poll_once()
            except SQLAlchemyError:
                logger.exception("Realtime event polling failed")
            await asyncio.sleep(self._interval_seconds)

    async def poll_once(self) -> None:
        now = datetime.now(UTC)
        async with self._session_factory() as session:
            await self._poll_domain_events(session)
            await self._poll_outbox_updates(session)
            await self._poll_test_chat_events(session)
        self._prune_seen(self._seen_events, now)
        self._prune_seen(self._seen_outbox_updates, now)
        self._prune_seen(
            self._seen_test_chat_events,
            now,
            retention=timedelta(days=8),
        )

    async def _poll_domain_events(self, session: AsyncSession) -> None:
        if self._event_cursor is None:
            return
        since = self._event_cursor - timedelta(seconds=EVENT_OVERLAP_SECONDS)
        rows = (
            await session.execute(
                select(
                    DomainEvent,
                    DialogOperatorAssignment.account_id,
                    AccountMembership.user_id,
                )
                .join(
                    DialogOperatorAssignment,
                    and_(
                        DialogOperatorAssignment.project_id == DomainEvent.project_id,
                        DialogOperatorAssignment.session_id == DomainEvent.session_id,
                    ),
                )
                .join(
                    AccountMembership,
                    and_(
                        AccountMembership.id == DialogOperatorAssignment.membership_id,
                        AccountMembership.account_id == DialogOperatorAssignment.account_id,
                    ),
                )
                .join(
                    ProjectOperator,
                    and_(
                        ProjectOperator.membership_id == AccountMembership.id,
                        ProjectOperator.project_id == DialogOperatorAssignment.project_id,
                        ProjectOperator.account_id == DialogOperatorAssignment.account_id,
                    ),
                )
                .where(
                    DomainEvent.occurred_at >= since,
                    AccountMembership.role == AccountRole.OPERATOR.value,
                    AccountMembership.status == "active",
                    ProjectOperator.status == "active",
                )
                .order_by(DomainEvent.occurred_at, DomainEvent.id)
            )
        ).all()

        for event, account_id, user_id in rows:
            event_key = _operator_event_key(event.id, account_id, user_id)
            if event_key in self._seen_events:
                continue
            self._seen_events[event_key] = event.occurred_at
            self._event_cursor = max(self._event_cursor, event.occurred_at)
            await self._publish_domain_event(
                session,
                event=event,
                account_id=account_id,
                user_id=user_id,
            )

    async def _publish_domain_event(
        self,
        session: AsyncSession,
        *,
        event: DomainEvent,
        account_id: str,
        user_id: str,
    ) -> None:
        message_ids = _message_ids(event)
        if not message_ids:
            return

        latest_message = await session.scalar(
            select(ChatMessage)
            .where(
                ChatMessage.project_id == event.project_id,
                ChatMessage.session_id == event.session_id,
            )
            .order_by(ChatMessage.created_at.desc(), ChatMessage.id.desc())
            .limit(1)
        )
        message_event_id = _realtime_event_id("message.created", event.id)
        await self._hub.publish(
            account_id=account_id,
            user_id=user_id,
            occurred_at=event.occurred_at,
            message={
                "type": "message.created",
                "event_id": message_event_id,
                "occurred_at": event.occurred_at.isoformat(),
                "data": {
                    "dialog_id": event.session_id,
                    "message_ids": message_ids,
                },
            },
        )

        if latest_message is None:
            return
        content = latest_message.content
        text = content.get("text") if isinstance(content, dict) else None
        preview = text[:PREVIEW_MAX_LENGTH] if isinstance(text, str) else None
        message_at = latest_message.created_at.isoformat()
        await self._hub.publish(
            account_id=account_id,
            user_id=user_id,
            occurred_at=latest_message.created_at,
            message={
                "type": "dialog.pool_updated",
                "event_id": _realtime_event_id("dialog.pool_updated", event.id),
                "occurred_at": event.occurred_at.isoformat(),
                "data": {
                    "dialog_id": event.session_id,
                    "last_message_id": latest_message.id,
                    "last_message_preview": preview,
                    "last_message_at": message_at,
                    "last_activity_at": message_at,
                },
            },
        )

    async def _poll_outbox_updates(self, session: AsyncSession) -> None:
        if self._outbox_cursor is None:
            return
        since = self._outbox_cursor - timedelta(seconds=EVENT_OVERLAP_SECONDS)
        rows = (
            await session.execute(
                select(
                    OutboxMessage,
                    DialogOperatorAssignment.account_id,
                    AccountMembership.user_id,
                )
                .join(
                    DialogOperatorAssignment,
                    and_(
                        DialogOperatorAssignment.project_id == OutboxMessage.project_id,
                        DialogOperatorAssignment.session_id == OutboxMessage.session_id,
                    ),
                )
                .join(
                    AccountMembership,
                    and_(
                        AccountMembership.id == DialogOperatorAssignment.membership_id,
                        AccountMembership.account_id == DialogOperatorAssignment.account_id,
                    ),
                )
                .join(
                    ProjectOperator,
                    and_(
                        ProjectOperator.membership_id == AccountMembership.id,
                        ProjectOperator.project_id == DialogOperatorAssignment.project_id,
                        ProjectOperator.account_id == DialogOperatorAssignment.account_id,
                    ),
                )
                .where(
                    OutboxMessage.updated_at >= since,
                    OutboxMessage.chat_message_id.is_not(None),
                    AccountMembership.role == AccountRole.OPERATOR.value,
                    AccountMembership.status == "active",
                    ProjectOperator.status == "active",
                )
                .order_by(OutboxMessage.updated_at, OutboxMessage.id)
            )
        ).all()

        for outbox_message, account_id, user_id in rows:
            updated_at = outbox_message.updated_at
            event_key = (
                f"{outbox_message.id}:{outbox_message.status}:"
                f"{updated_at.isoformat()}:{account_id}:{user_id}"
            )
            if event_key in self._seen_outbox_updates:
                continue
            self._seen_outbox_updates[event_key] = updated_at
            self._outbox_cursor = max(self._outbox_cursor, updated_at)
            await self._hub.publish(
                account_id=account_id,
                user_id=user_id,
                occurred_at=updated_at,
                message={
                    "type": "message.delivery_updated",
                    "event_id": _realtime_event_id(
                        "message.delivery_updated",
                        f"{outbox_message.id}:{outbox_message.status}:{updated_at.isoformat()}",
                    ),
                    "occurred_at": updated_at.isoformat(),
                    "data": {
                        "dialog_id": outbox_message.session_id,
                        "message_id": outbox_message.chat_message_id,
                        "delivery_status": outbox_message.status,
                    },
                },
            )

    async def _poll_test_chat_events(self, session: AsyncSession) -> None:
        if self._test_chat_cursor is None:
            return
        since = self._test_chat_cursor - timedelta(seconds=EVENT_OVERLAP_SECONDS)
        rows = (
            await session.execute(
                select(
                    AgentTestChatEvent,
                    AgentTestSession,
                    Project.account_id,
                    AgentTestMessage,
                    BackgroundJob,
                )
                .join(
                    AgentTestSession,
                    AgentTestSession.id == AgentTestChatEvent.test_session_id,
                )
                .join(Project, Project.id == AgentTestSession.project_id)
                .outerjoin(
                    AgentTestMessage,
                    AgentTestMessage.id == AgentTestChatEvent.message_id,
                )
                .outerjoin(
                    BackgroundJob,
                    BackgroundJob.id == AgentTestChatEvent.operation_id,
                )
                .where(AgentTestChatEvent.created_at >= since)
                .order_by(AgentTestChatEvent.created_at, AgentTestChatEvent.id)
            )
        ).all()
        for event, test_session, account_id, test_message, operation in rows:
            if self._test_chat_cursor < event.created_at:
                self._test_chat_cursor = event.created_at
            if event.event_type == "test.message.created" and test_message is None:
                continue
            if event.event_type == "test.operation.updated" and operation is None:
                continue
            memberships = (
                await session.scalars(
                    select(AccountMembership).where(
                        AccountMembership.account_id == account_id,
                        AccountMembership.role.in_(
                            (AccountRole.OWNER.value, AccountRole.ADMIN.value)
                        ),
                        AccountMembership.status == "active",
                    )
                )
            ).all()
            message = self._test_chat_event_message(
                event=event,
                test_session=test_session,
                test_message=test_message,
            )
            for membership in memberships:
                key = (event.id, account_id, membership.user_id)
                if key in self._seen_test_chat_events:
                    continue
                await self._hub.publish(
                    account_id=account_id,
                    user_id=membership.user_id,
                    message=message,
                    occurred_at=event.created_at,
                )
                self._seen_test_chat_events[key] = event.created_at

    @staticmethod
    def _test_chat_event_message(
        *,
        event: AgentTestChatEvent,
        test_session: AgentTestSession,
        test_message: AgentTestMessage | None,
    ) -> dict[str, Any]:
        occurred_at = event.created_at.isoformat()
        if event.event_type == "test.session.updated":
            data: dict[str, Any] = {
                "test_session_id": test_session.id,
                "current_run_id": test_session.current_run_id,
                "status": "paused" if test_session.is_paused else "active",
                "is_paused": test_session.is_paused,
                "last_activity_at": test_session.last_activity_at.isoformat(),
            }
        elif event.event_type == "test.message.created":
            if test_message is None:
                raise ValueError("Test-chat message event has no message")
            data = {
                "test_session_id": test_session.id,
                "message": {
                    "message_id": test_message.id,
                    "run_id": test_message.run_id,
                    "role": test_message.role,
                    "content": test_message.content,
                    "created_at": test_message.created_at.isoformat(),
                    "status": test_message.status,
                    "draft_revision": test_message.draft_revision,
                    "handoff_preview": (
                        {"reason": test_message.handoff_preview_reason}
                        if test_message.handoff_preview_reason is not None
                        else None
                    ),
                    "failure_code": test_message.failure_code,
                },
            }
        else:
            data = {
                "test_session_id": test_session.id,
                "operation_id": event.operation_id,
                "status": event.status,
                "error": (
                    {
                        "code": event.error_code or "operation_failed",
                        "message": "The operation failed.",
                    }
                    if event.status == "failed"
                    else None
                ),
            }
        return {
            "type": event.event_type,
            "event_id": _realtime_event_id(event.event_type, event.id),
            "occurred_at": occurred_at,
            "data": data,
        }

    @staticmethod
    def _prune_seen(
        seen: dict[Hashable, datetime],
        now: datetime,
        *,
        retention: timedelta | None = None,
    ) -> None:
        cutoff = now - (
            retention or timedelta(seconds=EVENT_DEDUPE_SECONDS)
        )
        for key, occurred_at in tuple(seen.items()):
            if occurred_at < cutoff:
                seen.pop(key, None)


async def _heartbeat_loop(
    websocket: WebSocket,
    connection: RealtimeConnection,
) -> None:
    while True:
        await asyncio.sleep(HEARTBEAT_INTERVAL_SECONDS)
        heartbeat_id = secrets.token_urlsafe(12)
        await connection.send_json({"type": "heartbeat", "event_id": heartbeat_id})
        try:
            while True:
                response = await asyncio.wait_for(
                    websocket.receive_json(),
                    timeout=HEARTBEAT_INTERVAL_SECONDS,
                )
                if (
                    isinstance(response, dict)
                    and response.get("type") == "heartbeat_ack"
                    and response.get("event_id") == heartbeat_id
                ):
                    break
        except TimeoutError:
            await websocket.close(code=4408, reason="heartbeat_timeout")
            return
        except ValueError:
            await websocket.close(code=4400, reason="invalid_client_message")
            return


@router.websocket("/ws")
async def realtime_websocket(websocket: WebSocket) -> None:
    """Realtime-события для доступных диалогов и изолированных тестовых чатов.

    Вход: query-параметр `ticket`, выданный через `/realtime/tickets`.
    Операторы должны иметь активное назначение, владельцы/администраторы —
    активное членство в аккаунте. Выход содержит production events, test-chat
    events и `heartbeat`; на heartbeat клиент отвечает `heartbeat_ack`.
    """
    token = websocket.query_params.get("ticket", "")
    try:
        identity = await _consume_ticket(token)
        if identity is not None and not await _has_realtime_access(*identity):
            await websocket.close(code=4403, reason="no_realtime_access")
            return
    except (RuntimeError, SQLAlchemyError):
        logger.exception("Could not validate realtime ticket")
        await websocket.close(code=1011, reason="ticket_validation_failed")
        return
    if identity is None:
        await websocket.close(code=4401, reason="invalid_or_expired_ticket")
        return

    hub: RealtimeHub | None = getattr(
        websocket.app.state,
        "realtime_hub",
        None,
    )
    if hub is None:
        await websocket.close(code=1011, reason="realtime_unavailable")
        return

    account_id, user_id = identity
    await websocket.accept()
    connection = await hub.connect(account_id, user_id, websocket)
    try:
        await _heartbeat_loop(websocket, connection)
    except WebSocketDisconnect:
        pass
    finally:
        await hub.disconnect(account_id, user_id, connection)
