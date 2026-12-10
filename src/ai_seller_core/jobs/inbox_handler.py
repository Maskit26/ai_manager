import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.dialog.runtime import (
    DialogRuntimeResult,
    InboundMessage,
    MessageSanitizer,
)
from ai_seller_core.dialog.session_service import (
    MessageInput,
    OutboundIntent,
    SessionContext,
    commit_turn,
    open_or_resume_session,
)
from ai_seller_core.persistence.agent_release_projection_service import (
    get_verified_release_runtime_snapshot,
)
from ai_seller_core.persistence.application_models import Escalation
from ai_seller_core.persistence.base import SessionFactory
from ai_seller_core.persistence.escalation_service import (
    handoff_dialog_to_operator,
)
from ai_seller_core.persistence.models import (
    AgentRelease,
    ChatMessage,
    DialogSession,
    InboxEvent,
    Project,
)
from ai_seller_core.persistence.session_lease import (
    SessionLease,
    release_session_lease,
    renew_session_lease,
)
from ai_seller_core.scenarios.config import ResponseSettings


async def _unpause_if_missed(
    db: AsyncSession,
    context: SessionContext,
) -> bool:
    latest_status = await db.scalar(
        select(Escalation.status)
        .where(
            Escalation.project_id == context.project_id,
            Escalation.session_id == context.session_id,
        )
        .order_by(Escalation.created_at.desc(), Escalation.id.desc())
        .limit(1)
    )
    if latest_status != "missed":
        return False
    await db.execute(
        update(DialogSession)
        .where(
            DialogSession.id == context.session_id,
            DialogSession.project_id == context.project_id,
            DialogSession.automation_paused.is_(True),
        )
        .values(automation_paused=False)
    )
    return True


@dataclass(frozen=True)
class InboundCommand:
    project_id: str
    channel_id: str
    customer_id: str
    external_chat_id: str
    text: str
    external_message_id: str | None


class EventDecoder(Protocol):
    """Decode canonical event metadata with buyer text in the top-level ``text`` key."""

    def decode(self, event: InboxEvent) -> InboundCommand: ...


class DialogRuntime(Protocol):
    async def respond(self, message: InboundMessage) -> str | DialogRuntimeResult: ...


RuntimeFactory = Callable[
    [str, str, dict[str, object]],
    DialogRuntime,
]


async def _reset_inbox_event_for_retry(
    inbox_event_id: str,
    lease: SessionLease,
    *,
    reason: str,
) -> None:
    async with SessionFactory() as db, db.begin():
        released = await release_session_lease(db, lease=lease)
        if not released:
            return
        event = await db.scalar(
            select(InboxEvent).where(InboxEvent.id == inbox_event_id).with_for_update()
        )
        if event is not None and event.status == "processing":
            event.status = "received"
            event.processed_at = None
            event.last_error = reason


def build_inbound_event_handler(
    *,
    worker_id: str,
    decoder: EventDecoder,
    sanitizer: MessageSanitizer,
    runtime_for_project: RuntimeFactory,
    lease_seconds: int,
    history_limit: int = 20,
) -> Callable[[dict[str, Any]], Awaitable[None]]:
    """Build the dialog job handler from application-specific dependencies.

    The release resolver must lock/read the project's agent in this transaction;
    no release ID is trusted from an incoming provider payload.
    """
    if not worker_id:
        raise ValueError("worker_id must not be empty")
    if lease_seconds < 3:
        raise ValueError("lease_seconds must be at least 3 seconds")
    if history_limit < 0:
        raise ValueError("history_limit must not be negative")

    async def process(payload: dict[str, Any]) -> None:
        inbox_event_id = str(payload["inbox_event_id"])

        async with SessionFactory() as db, db.begin():
            event = await db.scalar(
                select(InboxEvent).where(InboxEvent.id == inbox_event_id).with_for_update()
            )
            if event is None:
                raise LookupError(f"Inbox event {inbox_event_id!r} does not exist")
            if event.status in {"processed", "ignored", "failed"}:
                return

            if payload.get("project_id") != event.project_id:
                raise ValueError("Inbound job project_id does not match the inbox event")

            command = decoder.decode(event)
            if command.project_id != event.project_id:
                raise ValueError("Decoded command project_id does not match the inbox event")
            correlation_id = event.correlation_id
            sanitized_text = sanitizer.sanitize(command.text)
            if sanitized_text is None:
                event.normalized_event = {}
                event.status = "failed"
                event.last_error = "message_sanitization_failed"
                event.processed_at = datetime.now(UTC)
                return
            event.normalized_event = {
                **event.normalized_event,
                "text": sanitized_text,
            }

            event.status = "processing"
            event.processed_at = None
            event.last_error = None
            context: SessionContext | None = await open_or_resume_session(
                db,
                project_id=command.project_id,
                channel_id=command.channel_id,
                customer_id=command.customer_id,
                external_chat_id=command.external_chat_id,
                worker_id=worker_id,
                lease_seconds=lease_seconds,
                correlation_id=event.correlation_id,
            )
            if context is None:
                raise RuntimeError("Dialog session is currently leased by another worker")
            event.session_id = context.session_id
            release = await db.scalar(
                select(AgentRelease).where(
                    AgentRelease.id == context.release_id,
                    AgentRelease.project_id == context.project_id,
                )
            )
            if release is None:
                raise RuntimeError("Active agent release could not be loaded")
            project_currency = await db.scalar(
                select(Project.settings["currency"].as_string()).where(
                    Project.id == context.project_id
                )
            )
            release_snapshot = await get_verified_release_runtime_snapshot(db, release)
            response_settings = ResponseSettings.model_validate(
                release_snapshot.get("response_settings") or {}
            )
            automation_paused = await db.scalar(
                select(DialogSession.automation_paused).where(
                    DialogSession.id == context.session_id,
                    DialogSession.project_id == context.project_id,
                )
            )
            if automation_paused is None:
                raise RuntimeError("Dialog session could not be loaded")
            if automation_paused:
                automation_paused = not await _unpause_if_missed(db, context)
            history = await _load_history(
                db,
                session_id=context.session_id,
                limit=history_limit,
            )

        try:
            if automation_paused:
                response_text = DialogRuntimeResult(outbound_texts=())
            else:
                runtime = runtime_for_project(
                    context.project_id,
                    context.release_id,
                    release_snapshot,
                )
                response_text = await _respond_with_heartbeat(
                    runtime=runtime,
                    command=command,
                    context=context,
                    text=sanitized_text,
                    history=history,
                    project_currency=project_currency,
                    correlation_id=correlation_id,
                    lease_seconds=lease_seconds,
                )
        except asyncio.CancelledError:
            await _reset_inbox_event_for_retry(
                inbox_event_id,
                context.lease,
                reason="processing_cancelled",
            )
            raise
        except Exception:
            await _reset_inbox_event_for_retry(
                inbox_event_id,
                context.lease,
                reason="processing_failed",
            )
            raise

        try:
            async with SessionFactory() as db, db.begin():
                event = await db.get(InboxEvent, inbox_event_id)
                if event is None:
                    raise LookupError(f"Inbox event {inbox_event_id!r} does not exist")

                if isinstance(response_text, str):
                    result = DialogRuntimeResult(outbound_texts=(response_text,))
                elif isinstance(response_text, DialogRuntimeResult):
                    result = response_text
                else:
                    raise TypeError("Dialog runtime returned an unsupported result")
                if (
                    not result.outbound_texts
                    and not result.handoff_reason
                    and not automation_paused
                ):
                    raise RuntimeError("Dialog runtime returned no response or handoff")

                inbound = MessageInput(
                    role="user",
                    content={"text": sanitized_text},
                    external_message_id=command.external_message_id,
                )
                outbound = tuple(
                    MessageInput(role="assistant", content={"text": text})
                    for text in result.outbound_texts
                )
                outbox = tuple(
                    OutboundIntent(
                        payload={"text": text},
                        idempotency_key=(
                            f"inbox-reply:{inbox_event_id}"
                            if len(result.outbound_texts) == 1
                            else f"inbox-reply:{inbox_event_id}:{index}"
                        ),
                        correlation_id=event.correlation_id,
                    )
                    for index, text in enumerate(result.outbound_texts)
                )
                if result.handoff_reason:
                    project = await db.get(Project, context.project_id)
                    if project is None:
                        raise RuntimeError("Dialog project could not be loaded")
                    await handoff_dialog_to_operator(
                        db,
                        account_id=project.account_id,
                        project_id=context.project_id,
                        session_id=context.session_id,
                        reason=result.handoff_reason[:200],
                        summary="No published scenario matched the inbound message.",
                        occurred_at=datetime.now(UTC),
                        operator_accept_timeout_seconds=(
                            response_settings.operator_accept_timeout_seconds
                        ),
                        operator_search_window_minutes=(
                            response_settings.operator_search_window_minutes
                        ),
                        after_missed_action=response_settings.after_missed_action,
                        correlation_id=event.correlation_id,
                    )
                logging.getLogger(__name__).debug(
                    "Dialog turn ready for commit",
                    extra={
                        "inbox_event_id": inbox_event_id,
                        "correlation_id": event.correlation_id,
                        "session_id": context.session_id,
                        "outbound_count": len(outbound),
                        "outbox_count": len(outbox),
                        "handoff": result.handoff_reason is not None,
                    },
                )
                await commit_turn(
                    db,
                    lease=context.lease,
                    inbound=inbound,
                    outbound=outbound,
                    outbox=outbox,
                    correlation_id=event.correlation_id,
                    active_scenario_id=result.active_scenario_id,
                    active_node_id=result.active_node_id,
                    update_llm_cursor=result.stage_complete is not None,
                    variable_updates=result.variable_updates,
                )
                event.status = "processed"
                event.processed_at = datetime.now(UTC)
        except asyncio.CancelledError:
            await _reset_inbox_event_for_retry(
                inbox_event_id,
                context.lease,
                reason="commit_cancelled",
            )
            raise
        except Exception:
            await _reset_inbox_event_for_retry(
                inbox_event_id,
                context.lease,
                reason="commit_failed",
            )
            raise
        logging.getLogger(__name__).debug(
            "Dialog turn committed",
            extra={
                "inbox_event_id": inbox_event_id,
                "correlation_id": correlation_id,
                "session_id": context.session_id,
                "status": "processed",
            },
        )

    return process


async def _load_history(
    db: AsyncSession,
    *,
    session_id: str,
    limit: int,
) -> tuple[dict[str, object], ...]:
    if limit == 0:
        return ()
    rows = (
        await db.scalars(
            select(ChatMessage)
            .where(ChatMessage.session_id == session_id)
            .order_by(ChatMessage.created_at.desc(), ChatMessage.id.desc())
            .limit(limit)
        )
    ).all()
    history = []
    for message in reversed(rows):
        if message.role not in {"user", "assistant"}:
            continue
        if not isinstance(message.content, dict):
            raise ValueError(f"Chat message {message.id!r} content must be an object")
        text_content = message.content.get("text")
        if not isinstance(text_content, str):
            raise ValueError(f"Chat message {message.id!r} must contain text content")
        history.append({"role": message.role, "content": text_content})
    return tuple(history)


async def _respond_with_heartbeat(
    *,
    runtime: DialogRuntime,
    command: InboundCommand,
    context: SessionContext,
    text: str,
    history: tuple[dict[str, object], ...],
    project_currency: str | None,
    correlation_id: str,
    lease_seconds: int,
) -> str | DialogRuntimeResult:
    task = asyncio.create_task(
        runtime.respond(
            InboundMessage(
                project_id=command.project_id,
                session_id=context.session_id,
                text=text,
                correlation_id=correlation_id,
                history=history,
                active_scenario_id=getattr(context, "active_scenario_id", None),
                active_node_id=getattr(context, "active_node_id", None),
                variables=getattr(context, "variables", {}),
                project_currency=project_currency,
            )
        )
    )
    interval = max(1.0, lease_seconds / 3)
    try:
        while True:
            try:
                return await asyncio.wait_for(asyncio.shield(task), timeout=interval)
            except TimeoutError:
                async with SessionFactory() as db, db.begin():
                    renewed = await renew_session_lease(
                        db,
                        lease=context.lease,
                        lease_seconds=lease_seconds,
                    )
                if renewed is None:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                    raise RuntimeError(
                        "Session lease was fenced during dialog generation"
                    ) from None
    except asyncio.CancelledError:
        task.cancel()
        await asyncio.gather(task, return_exceptions=True)
        raise
