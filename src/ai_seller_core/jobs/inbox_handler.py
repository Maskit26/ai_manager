import asyncio
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol
from uuid import uuid4

from sqlalchemy import func, select, update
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
from ai_seller_core.dialog.settings import (
    DialogSettingsV1,
    contains_any_phrase,
    is_within_schedule,
    outbound_delay_seconds,
    split_outbound_texts,
)
from ai_seller_core.dialog.tool_executor import buyer_business_run
from ai_seller_core.jobs.outbox import enqueue_outbound_message
from ai_seller_core.persistence.agent_release_projection_service import (
    get_verified_release_runtime_snapshot,
)
from ai_seller_core.persistence.application_models import Escalation
from ai_seller_core.persistence.base import SessionFactory
from ai_seller_core.persistence.catalog_models import CustomerContactCollection
from ai_seller_core.persistence.customer_service import (
    CustomerCollectionError,
    CustomerIdentityMismatch,
    CustomerLimitExceeded,
    _collection_callback_action,
    accept_customer_collection_answer,
    bind_session_customer,
    build_buyer_business_messages,
    customer_collection_ready,
    customer_collection_skipped,
    customer_context_closed_at,
    customer_pending_context,
    customer_pending_context_matches,
    dialog_customer_identity,
    enqueue_customer_pending_event,
    is_customer_collection_skip_text,
    load_buyer_business_run,
    persist_buyer_business_run,
    prepare_customer_collection_question,
    resolve_inbound_customer,
    skip_inbox_customer_collection,
    validate_buyer_business_proposal,
)
from ai_seller_core.persistence.dialog_settings_service import get_active_dialog_settings
from ai_seller_core.persistence.escalation_service import (
    handoff_dialog_to_operator,
)
from ai_seller_core.persistence.knowledge_service import (
    get_active_knowledge_generation,
    get_active_knowledge_settings,
)
from ai_seller_core.persistence.models import (
    Agent,
    AgentRelease,
    Channel,
    ChatMessage,
    DialogSession,
    InboxEvent,
    OutboxMessage,
    Project,
)
from ai_seller_core.persistence.safe_json import project_ai_history, project_ai_variables
from ai_seller_core.persistence.session_lease import (
    SessionLease,
    release_session_lease,
    renew_session_lease,
)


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
    if latest_status == "missed":
        await db.execute(
            update(DialogSession)
            .where(
                DialogSession.id == context.session_id,
                DialogSession.project_id == context.project_id,
                DialogSession.automation_paused.is_(True),
            )
            .values(automation_paused=False, automation_resume_at=None)
        )
        return True

    resume_result = await db.execute(
        update(DialogSession)
        .where(
            DialogSession.id == context.session_id,
            DialogSession.project_id == context.project_id,
            DialogSession.automation_paused.is_(True),
            DialogSession.automation_resume_at.is_not(None),
            DialogSession.automation_resume_at <= datetime.now(UTC),
        )
        .values(automation_paused=False, automation_resume_at=None)
        .returning(DialogSession.id)
    )
    return resume_result.scalar_one_or_none() is not None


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
    [str, str, dict[str, object], str | None],
    DialogRuntime,
]


def _snapshot_requires_semantic_embeddings(
    release_snapshot: dict[str, object],
) -> bool:
    scenario_graph = release_snapshot.get("scenario_graph")
    if not isinstance(scenario_graph, dict):
        return False
    scenarios = scenario_graph.get("scenarios")
    if not isinstance(scenarios, list):
        return False
    for scenario in scenarios:
        if not isinstance(scenario, dict):
            continue
        nodes = scenario.get("nodes")
        if not isinstance(nodes, list):
            continue
        for node in nodes:
            if not isinstance(node, dict):
                continue
            conditions = node.get("conditions")
            if not isinstance(conditions, list):
                continue
            if any(
                isinstance(condition, dict) and condition.get("match_type") == "semantic"
                for condition in conditions
            ):
                return True
    return False


async def _active_knowledge_generation_model_id(
    db: AsyncSession,
    *,
    project_id: str,
) -> str | None:
    knowledge_settings = await get_active_knowledge_settings(
        db,
        project_id=project_id,
    )
    active_generation = await get_active_knowledge_generation(
        db,
        project_id=project_id,
        generation_id=(
            knowledge_settings.active_generation_id if knowledge_settings is not None else None
        ),
    )
    if active_generation is None or active_generation.status != "active":
        return None
    return active_generation.model_id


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


def _resolve_media_reply(
    settings: DialogSettingsV1,
    media_items: list[dict[str, Any]],
) -> tuple[str | None, str | None]:
    fallback_texts: list[str] = []
    for media_item in media_items:
        kind = media_item.get("kind")
        if kind == "audio":
            mode = settings.media.audio.mode
            fallback_text = settings.media.audio.fallback_text
        elif kind == "image":
            mode = settings.media.image.mode
            fallback_text = settings.media.image.fallback_text
        elif kind == "video":
            mode = settings.media.video.mode
            fallback_text = settings.media.video.fallback_text
        else:
            if media_item.get("is_pdf") is True and settings.media.files.pdf_processing:
                return None, "media_pdf_processing_unavailable"
            mode = settings.media.files.unsupported_action
            fallback_text = settings.media.files.fallback_text

        if mode == "ignore":
            continue
        if mode == "fallback_reply":
            if not fallback_text:
                raise ValueError("Media fallback reply must not be empty")
            if fallback_text not in fallback_texts:
                fallback_texts.append(fallback_text)
            continue
        return None, f"media_processing_unavailable:{kind}:{mode}"

    return ("\n".join(fallback_texts) or None), None


def _join_buffered_messages(
    messages: list[tuple[datetime, str, str]],
) -> str:
    messages.sort(key=lambda item: (item[0], item[1]))
    return "\n".join(text for _, _, text in messages if text)


async def _deliver_collection_question(
    db: AsyncSession,
    *,
    event: InboxEvent,
    context: SessionContext,
    error: str | None = None,
) -> None:
    channel = await db.get(Channel, (event.project_id, event.channel_id))
    if channel.provider == "website":
        # The authenticated website adapter renders GET /chat/customer-collection.
        return
    try:
        question = await prepare_customer_collection_question(
            db, project_id=context.project_id, session_id=context.session_id
        )
    except CustomerCollectionError as exc:
        if exc.code not in {
            "customer_collection_not_configured",
            "customer_collection_private_chat_required",
        }:
            raise
        key = f"customer-unavailable:{event.id}"
        if await db.scalar(
            select(OutboxMessage.id).where(
                OutboxMessage.project_id == event.project_id,
                OutboxMessage.idempotency_key == key,
            )
        ):
            return
        dialog = await db.get(DialogSession, context.session_id)
        text = (
            "Для заполнения контактов напишите боту в личный чат. "
            "Чтобы продолжить без контактов, отправьте «Пропустить форму»."
            if exc.code == "customer_collection_private_chat_required"
            else "Форма контактов пока недоступна. Пожалуйста, обратитесь к продавцу."
        )
        message = ChatMessage(
            id=str(uuid4()),
            project_id=context.project_id,
            channel_id=event.channel_id,
            session_id=context.session_id,
            role="assistant",
            content={
                "source": "customer_collection",
                "text": text,
                "dialog_context": {
                    "generation": dialog.reopen_count,
                    "release_id": dialog.release_id,
                    "version": dialog.version,
                },
            },
            delivery_status="pending",
        )
        db.add(message)
        await db.flush()
        await enqueue_outbound_message(
            db,
            project_id=context.project_id,
            channel_id=event.channel_id,
            session_id=context.session_id,
            chat_message_id=message.id,
            payload={"text": text},
            idempotency_key=key,
            correlation_id=event.correlation_id,
            lease=context.lease,
        )
        return
    if question is None:
        return
    content = question.content
    text = content["text"]
    if "«Пропустить форму»" not in text:
        text += "\nЧтобы продолжить без контактов, отправьте «Пропустить форму»."
    if "consent" in content:
        text += "\n" + content["consent"]["text"]
    if error:
        text = error + "\n" + text
    body: dict[str, Any] = {"text": text}
    labels = {
        "skip": "Пропустить",
        "accept": "Согласен",
        "decline": "Не согласен",
        "skip_form": "Продолжить без контактов",
    }
    actions = [
        {"id": action, "label": labels[action], "payload": token}
        for action, token in content.get("actions", {}).items()
    ]
    if actions:
        body["actions"] = actions
    delivery = await enqueue_outbound_message(
        db,
        project_id=context.project_id,
        channel_id=event.channel_id,
        session_id=context.session_id,
        chat_message_id=question.id,
        payload=body,
        idempotency_key=(
            f"customer-question:{question.id}:{event.id}"
            if error
            else f"customer-question:{question.id}"
        ),
        correlation_id=event.correlation_id,
        lease=context.lease,
    )
    if delivery.status in {"pending", "retrying"}:
        question.delivery_status = "pending"


async def _gate_customer_input(
    db: AsyncSession,
    *,
    event: InboxEvent,
    context: SessionContext,
    decision: dict[str, bool] | None = None,
) -> bool:
    """Consume service answers or park business input before constructing any AI objects."""
    dialog = await db.get(DialogSession, context.session_id)
    event.session_id = dialog.id
    channel = await db.get(Channel, (event.project_id, event.channel_id))
    identity = await dialog_customer_identity(db, dialog=dialog, channel=channel)
    ready = identity is not None and await customer_collection_ready(
        db,
        project_id=event.project_id,
        customer_id=dialog.customer_record_id,
        identity_id=identity.id,
    )
    skipped = identity is not None and await customer_collection_skipped(
        db,
        project_id=event.project_id,
        customer_id=dialog.customer_record_id,
        identity_id=identity.id,
    )
    if decision is not None:
        decision.update(ready=ready, skipped=skipped)
    allowed = ready or skipped
    if event.event_type == "message" and is_customer_collection_skip_text(
        event.normalized_event.get("text")
    ):
        # Whole-form refusal is independent of channel and current field.
        await skip_inbox_customer_collection(db, inbox_event_id=event.id)
        event.status = "processed"
        event.last_error = "customer_collection_answer"
        event.processed_at = datetime.now(UTC)
        event.normalized_event = {**event.normalized_event, "text": ""}
        return True
    questions = (
        await db.scalars(
            select(ChatMessage)
            .where(
                ChatMessage.project_id == event.project_id,
                ChatMessage.session_id == dialog.id,
                ChatMessage.content["source"].as_string() == "customer_collection",
                ChatMessage.content["collection_id"].as_string().is_not(None),
            )
            .order_by(ChatMessage.created_at.desc(), ChatMessage.id.desc())
        )
    ).all()
    bound = event.normalized_event.get("customer_collection")
    question = None
    if isinstance(bound, dict):
        question = next((q for q in questions if q.id == bound.get("question_id")), None)
    elif event.event_type == "callback":
        question = next(
            (
                q
                for q in questions
                if _collection_callback_action(
                    event.normalized_event.get("text"), q.content.get("actions", {})
                )
            ),
            None,
        )
    if question is None and not event.normalized_event.get("customer_pending"):
        question = next((q for q in questions if q.created_at <= event.received_at), None)
        if allowed and question is not None:
            decided_at = await db.scalar(
                select(
                    func.coalesce(
                        CustomerContactCollection.completed_at, CustomerContactCollection.skipped_at
                    )
                ).where(
                    CustomerContactCollection.id == question.content.get("collection_id"),
                    CustomerContactCollection.project_id == event.project_id,
                )
            )
            if decided_at is not None and event.received_at > decided_at:
                question = None
    if question is not None or bound is not None:
        if (
            question is None
            or question.content.get("dialog_generation") != dialog.reopen_count
            or question.content.get("dialog_version", dialog.version) != dialog.version
        ):
            event.status = "ignored"
            event.last_error = "customer_collection_context_stale"
        else:
            error = None
            try:
                receipt = await accept_customer_collection_answer(
                    db, inbox_event_id=event.id, question_id=question.id
                )
                if isinstance(receipt.get("error"), dict):
                    error = receipt["error"]["reason"]
            except CustomerCollectionError as exc:
                if exc.status_code not in {401, 409, 422}:
                    raise
                error = "Ответ не принят. Повторите ответ на текущий вопрос."
            event.status = "processed"
            event.last_error = "customer_collection_answer"
            await _deliver_collection_question(db, event=event, context=context, error=error)
        event.processed_at = datetime.now(UTC)
        # The canonical value lives in the draft/profile. A retry must never
        # replay a contact answer as ordinary dialog input or log driver params.
        event.normalized_event = {**event.normalized_event, "text": ""}
        return True
    oldest_ready_input = None
    if allowed:
        oldest_ready_input = await enqueue_customer_pending_event(
            db, dialog=dialog, current_event_id=event.id
        )
    pending = event.normalized_event.get("customer_pending")
    if pending is not None:
        if not await customer_pending_context_matches(db, event=event, dialog=dialog):
            event.status = "ignored"
            event.last_error = "customer_pending_context_stale"
            event.processed_at = datetime.now(UTC)
            return True
    earlier = (
        await db.scalars(
            select(InboxEvent)
            .where(
                InboxEvent.project_id == event.project_id,
                InboxEvent.session_id == dialog.id,
                InboxEvent.id != event.id,
                InboxEvent.status.in_(("waiting_customer", "received", "processing")),
                InboxEvent.normalized_event["customer_pending"].is_not(None),
            )
            .order_by(InboxEvent.received_at, InboxEvent.id)
        )
    ).all()
    earlier = [
        e for e in earlier if await customer_pending_context_matches(db, event=e, dialog=dialog)
    ]
    if (
        allowed
        and oldest_ready_input in (None, event.id)
        and (not earlier or (event.received_at, event.id) < (earlier[0].received_at, earlier[0].id))
    ):
        return False
    if pending is None:
        root_id = (
            earlier[0].normalized_event["customer_pending"]["root_id"] if earlier else event.id
        )
        event.normalized_event = {
            **event.normalized_event,
            "customer_pending": {"root_id": root_id},
            **(
                {"customer_cursor": customer_pending_context(dialog)} if root_id == event.id else {}
            ),
        }
    event.status = "waiting_customer"
    event.processed_at = None
    event.last_error = None
    if allowed:
        await enqueue_customer_pending_event(db, dialog=dialog)
    else:
        await _deliver_collection_question(db, event=event, context=context)
    return True


def build_inbound_event_handler(
    *,
    worker_id: str,
    decoder: EventDecoder,
    sanitizer: MessageSanitizer,
    runtime_for_project: RuntimeFactory,
    lease_seconds: int,
    history_limit: int | None = None,
) -> Callable[[dict[str, Any]], Awaitable[None]]:
    """Build the dialog job handler from application-specific dependencies.

    The release resolver must lock/read the project's agent in this transaction;
    no release ID is trusted from an incoming provider payload.
    """
    if not worker_id:
        raise ValueError("worker_id must not be empty")
    if lease_seconds < 3:
        raise ValueError("lease_seconds must be at least 3 seconds")
    if history_limit is not None and history_limit < 0:
        raise ValueError("history_limit must not be negative")

    async def process(payload: dict[str, Any]) -> None:
        inbox_event_id = str(payload["inbox_event_id"])
        buffered_sibling_ids: tuple[str, ...] = ()
        buffered_media_items: list[dict[str, Any]] = []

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

            resume_root_id = payload.get("customer_pending_root_id")
            if isinstance(resume_root_id, str) and not event.normalized_event.get(
                "customer_pending"
            ):
                root = await db.get(InboxEvent, resume_root_id)
                if root is None or root.project_id != event.project_id:
                    raise ValueError("Invalid pending input cursor")
                event.session_id = root.session_id
                event.normalized_event = {
                    **event.normalized_event,
                    "customer_pending": {"root_id": root.id},
                }

            command = decoder.decode(event)
            if command.project_id != event.project_id:
                raise ValueError("Decoded command project_id does not match the inbox event")
            correlation_id = event.correlation_id
            raw_media = event.normalized_event.get("media", [])
            if not isinstance(raw_media, list) or any(
                not isinstance(item, dict) for item in raw_media
            ):
                event.status = "failed"
                event.last_error = "invalid_inbound_media"
                event.processed_at = datetime.now(UTC)
                return
            buffered_media_items.extend(raw_media)
            sanitized_text = (
                "" if raw_media and not command.text else sanitizer.sanitize(command.text)
            )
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
            from ai_seller_core.persistence.customer_service import (
                normalize_lead_answer,
                process_buyer_lead_input,
            )

            if event.normalized_event.get("lead_action"):
                known_dialog = await db.scalar(
                    select(DialogSession.id).where(
                        DialogSession.project_id == command.project_id,
                        DialogSession.channel_id == command.channel_id,
                        DialogSession.external_chat_id == command.external_chat_id,
                        DialogSession.customer_id == command.customer_id,
                        DialogSession.state == "active",
                    )
                )
                if known_dialog is None:
                    event.status, event.last_error = "ignored", "lead_context_stale"
                    event.processed_at = datetime.now(UTC)
                    return
            customer = None
            customer_limit_exceeded = False
            try:
                customer = await resolve_inbound_customer(
                    db,
                    project_id=command.project_id,
                    channel_id=command.channel_id,
                    external_customer_id=command.customer_id,
                    external_chat_id=command.external_chat_id,
                )
            except CustomerLimitExceeded:
                customer_limit_exceeded = True
                logging.getLogger(__name__).info(
                    "Customer capacity reached",
                    extra={
                        "project_id": command.project_id,
                        "inbox_event_id": inbox_event_id,
                        "error_code": "customer_limit_exceeded",
                    },
                )
            except CustomerIdentityMismatch:
                event.status = "failed"
                event.last_error = "customer_identity_mismatch"
                event.processed_at = datetime.now(UTC)
                return
            previous_dialog = await db.scalar(
                select(DialogSession)
                .where(
                    DialogSession.project_id == command.project_id,
                    DialogSession.channel_id == command.channel_id,
                    DialogSession.external_chat_id == command.external_chat_id,
                )
                .with_for_update()
            )
            if previous_dialog is not None:
                last_closed_at = await customer_context_closed_at(db, dialog=previous_dialog)
                stale = previous_dialog.state == "closed" and (
                    event.event_type == "callback"
                    or normalize_lead_answer(command.text) is not None
                    or previous_dialog.closed_at is not None
                    and event.received_at <= previous_dialog.closed_at
                )
                stale = stale or (
                    last_closed_at is not None and event.received_at <= last_closed_at
                )
                if event.normalized_event.get("customer_pending") is not None:
                    active_release_id = await db.scalar(
                        select(Agent.active_release_id).where(
                            Agent.project_id == command.project_id
                        )
                    )
                    stale = (
                        stale
                        or active_release_id != previous_dialog.release_id
                        or not (
                            await customer_pending_context_matches(
                                db, event=event, dialog=previous_dialog
                            )
                        )
                    )
                if stale:
                    event.status = "ignored"
                    event.last_error = "customer_pending_context_stale"
                    event.processed_at = datetime.now(UTC)
                    return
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
            if customer is not None:
                dialog = await db.get(DialogSession, context.session_id)
                if dialog is None:
                    raise RuntimeError("Dialog session could not be loaded")
                bind_session_customer(
                    dialog, customer=customer, external_customer_id=command.customer_id
                )
            if event.normalized_event.get("lead_action"):
                await process_buyer_lead_input(db, context=context, event=event)
                return
            collection_decision: dict[str, bool] = {}
            if not customer_limit_exceeded and await _gate_customer_input(
                db, event=event, context=context, decision=collection_decision
            ):
                await release_session_lease(db, lease=context.lease)
                return
            if (
                customer is not None
                and await process_buyer_lead_input(db, context=context, event=event) is not None
            ):
                return
            turn_context = customer_pending_context(await db.get(DialogSession, context.session_id))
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
            dialog_settings_record = await get_active_dialog_settings(
                db,
                project_id=context.project_id,
            )
            dialog_settings = DialogSettingsV1.model_validate(dialog_settings_record.settings)
            if dialog_settings.outbound_splitting.interrupt_on_customer_message:
                await db.execute(
                    update(OutboxMessage)
                    .where(
                        OutboxMessage.project_id == context.project_id,
                        OutboxMessage.session_id == context.session_id,
                        OutboxMessage.idempotency_key.like("inbox-reply:%"),
                        OutboxMessage.status.in_(("pending", "retrying")),
                    )
                    .values(status="cancelled")
                )
            if dialog_settings.inbound_buffer.enabled and not event.normalized_event.get(
                "customer_pending"
            ):
                sibling_events = await db.scalars(
                    select(InboxEvent)
                    .where(
                        InboxEvent.project_id == context.project_id,
                        InboxEvent.channel_id == command.channel_id,
                        InboxEvent.id != inbox_event_id,
                        InboxEvent.event_type == "message",
                        InboxEvent.status == "queued",
                        InboxEvent.normalized_event["customer_collection"].is_(None),
                        InboxEvent.normalized_event["customer_pending"].is_(None),
                        InboxEvent.normalized_event["external_chat_id"].as_string()
                        == command.external_chat_id,
                        InboxEvent.normalized_event["customer_id"].as_string()
                        == command.customer_id,
                    )
                    .order_by(InboxEvent.received_at, InboxEvent.id)
                    .with_for_update(skip_locked=True)
                )
                buffered_messages = [(event.received_at, event.id, sanitized_text)]
                sibling_ids: list[str] = []
                for sibling_event in sibling_events:
                    if await _gate_customer_input(db, event=sibling_event, context=context):
                        continue
                    sibling_media = sibling_event.normalized_event.get("media", [])
                    if not isinstance(sibling_media, list) or any(
                        not isinstance(item, dict) for item in sibling_media
                    ):
                        sibling_event.status = "failed"
                        sibling_event.last_error = "invalid_inbound_media"
                        sibling_event.processed_at = datetime.now(UTC)
                        continue
                    sibling_text = sibling_event.normalized_event.get("text", "")
                    if not isinstance(sibling_text, str):
                        sibling_event.status = "failed"
                        sibling_event.last_error = "invalid_buffered_message_text"
                        sibling_event.processed_at = datetime.now(UTC)
                        continue
                    sanitized_sibling_text = (
                        ""
                        if sibling_media and not sibling_text
                        else sanitizer.sanitize(sibling_text)
                    )
                    if sanitized_sibling_text is None:
                        sibling_event.status = "failed"
                        sibling_event.last_error = "message_sanitization_failed"
                        sibling_event.processed_at = datetime.now(UTC)
                        continue
                    sibling_event.normalized_event = {
                        **sibling_event.normalized_event,
                        "text": sanitized_sibling_text,
                    }
                    sibling_ids.append(sibling_event.id)
                    buffered_media_items.extend(sibling_media)
                    buffered_messages.append(
                        (
                            sibling_event.received_at,
                            sibling_event.id,
                            sanitized_sibling_text,
                        )
                    )
                sanitized_text = _join_buffered_messages(buffered_messages)
                buffered_sibling_ids = tuple(sibling_ids)
            media_fallback_reply, media_error = _resolve_media_reply(
                dialog_settings,
                buffered_media_items,
            )
            if media_error is not None:
                event.status = "failed"
                event.last_error = media_error
                event.processed_at = datetime.now(UTC)
                return
            media_only_ignored = (
                bool(buffered_media_items)
                and not sanitized_text.strip()
                and media_fallback_reply is None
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
            stop_phrase_matched = contains_any_phrase(
                sanitized_text,
                dialog_settings.operator.stop_phrases,
            )
            resume_phrase_matched = contains_any_phrase(
                sanitized_text,
                dialog_settings.operator.resume_phrases,
            )
            if stop_phrase_matched:
                await db.execute(
                    update(DialogSession)
                    .where(
                        DialogSession.id == context.session_id,
                        DialogSession.project_id == context.project_id,
                    )
                    .values(
                        automation_paused=True,
                        automation_resume_at=None,
                    )
                )
                automation_paused = True
            elif resume_phrase_matched:
                await db.execute(
                    update(DialogSession)
                    .where(
                        DialogSession.id == context.session_id,
                        DialogSession.project_id == context.project_id,
                    )
                    .values(
                        automation_paused=False,
                        automation_resume_at=None,
                    )
                )
                automation_paused = False
            project_timezone = await db.scalar(
                select(Project.timezone).where(Project.id == context.project_id)
            )
            if project_timezone is None:
                raise RuntimeError("Dialog project timezone could not be loaded")
            schedule_open = is_within_schedule(
                dialog_settings.schedule,
                now=datetime.now(UTC),
                project_timezone=project_timezone,
            )
            response_suppressed = automation_paused or not schedule_open or media_only_ignored
            effective_history_limit = dialog_settings.history.max_messages
            if history_limit is not None:
                effective_history_limit = min(effective_history_limit, history_limit)
            history = await _load_history(
                db,
                session_id=context.session_id,
                limit=effective_history_limit,
                max_age_seconds=dialog_settings.history.max_age_seconds,
            )
            business_run = (
                await load_buyer_business_run(
                    db,
                    context=context,
                    inbox_id=inbox_event_id,
                    text=sanitized_text,
                )
                if _snapshot_has_buyer_llm(release_snapshot)
                else None
            )

        try:
            if response_suppressed:
                response_text = DialogRuntimeResult(outbound_texts=())
            elif customer_limit_exceeded:
                response_text = DialogRuntimeResult(
                    outbound_texts=(
                        "Сейчас не удаётся начать новое обращение. Пожалуйста, попробуйте позже.",
                    )
                )
            elif media_fallback_reply and not sanitized_text.strip():
                response_text = DialogRuntimeResult(outbound_texts=(media_fallback_reply,))
            else:
                active_embedding_model_id = None
                if _snapshot_requires_semantic_embeddings(release_snapshot):
                    async with SessionFactory() as model_db, model_db.begin():
                        active_embedding_model_id = await _active_knowledge_generation_model_id(
                            model_db,
                            project_id=context.project_id,
                        )
                runtime = runtime_for_project(
                    context.project_id,
                    context.release_id,
                    release_snapshot,
                    active_embedding_model_id,
                )
                if business_run is not None:
                    from ai_seller_core.persistence.customer_service import buyer_business_variables

                    context = replace(
                        context,
                        variables=buyer_business_variables(
                            business_run,
                            context.variables,
                            release_snapshot,
                        ),
                    )
                with buyer_business_run(business_run):
                    response_text = await _respond_with_heartbeat(
                        runtime=runtime,
                        command=command,
                        context=context,
                        text=sanitized_text,
                        history=history,
                        project_currency=project_currency,
                        dialog_settings=dialog_settings.model_dump(mode="json"),
                        correlation_id=correlation_id,
                        lease_seconds=lease_seconds,
                        customer_collection_ready=collection_decision.get("ready", False),
                        customer_collection_skipped=collection_decision.get("skipped", False),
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
                event = await db.scalar(
                    select(InboxEvent).where(InboxEvent.id == inbox_event_id).with_for_update()
                )
                if event is None:
                    raise LookupError(f"Inbox event {inbox_event_id!r} does not exist")

                # The first worker need not receive the oldest provider event.
                # Lock a shared cursor before the session, including when that
                # cursor's own input has not been processed yet.
                pending = event.normalized_event.get("customer_pending")
                pending_root = None
                if isinstance(pending, dict):
                    pending_root = await db.scalar(
                        select(InboxEvent)
                        .where(
                            InboxEvent.id == pending["root_id"],
                            InboxEvent.project_id == event.project_id,
                        )
                        .with_for_update()
                    )
                # Match form/command lock order before the shared session row.
                await db.scalar(
                    select(Project.id).where(Project.id == context.project_id).with_for_update()
                )
                current_dialog = await db.scalar(
                    select(DialogSession)
                    .where(
                        DialogSession.project_id == context.project_id,
                        DialogSession.id == context.session_id,
                    )
                    .with_for_update()
                )
                active_release_id = await db.scalar(
                    select(Agent.active_release_id).where(Agent.project_id == context.project_id)
                )
                if (
                    current_dialog is None
                    or current_dialog.state != "active"
                    or customer_pending_context(current_dialog) != turn_context
                    or active_release_id != context.release_id
                ):
                    event.status = "ignored"
                    event.processed_at = datetime.now(UTC)
                    event.last_error = "customer_pending_context_stale"
                    await release_session_lease(db, lease=context.lease)
                    return

                if isinstance(response_text, str):
                    result = DialogRuntimeResult(outbound_texts=(response_text,))
                elif isinstance(response_text, DialogRuntimeResult):
                    result = response_text
                else:
                    raise TypeError("Dialog runtime returned an unsupported result")
                if media_fallback_reply and sanitized_text.strip() and not response_suppressed:
                    result = replace(
                        result,
                        outbound_texts=(
                            *result.outbound_texts,
                            media_fallback_reply,
                        ),
                    )
                result = replace(
                    result,
                    outbound_texts=split_outbound_texts(
                        result.outbound_texts,
                        dialog_settings.outbound_splitting,
                    ),
                )
                if (
                    not result.outbound_texts
                    and not result.handoff_reason
                    and not response_suppressed
                ):
                    raise RuntimeError("Dialog runtime returned no response or handoff")

                await validate_buyer_business_proposal(db, run=business_run)
                business_messages = build_buyer_business_messages(business_run)
                split_business_messages = []
                for item in business_messages:
                    if item["source"] != "lead_confirmation":
                        split_business_messages.append(item)
                        continue
                    chunks = split_outbound_texts(
                        (item["text"],), dialog_settings.outbound_splitting
                    )
                    for chunk in chunks[:-1]:
                        split_business_messages.append(
                            {**item, "id": str(uuid4()), "source": "lead_preview", "text": chunk}
                        )
                    split_business_messages.append({**item, "text": chunks[-1]})
                business_messages = split_business_messages
                if business_run is not None:
                    business_run.rendered_messages = business_messages
                first_business_index = len(result.outbound_texts)
                result = replace(
                    result,
                    outbound_texts=(
                        *result.outbound_texts,
                        *(item["text"] for item in business_messages),
                    ),
                )
                business_by_index = {
                    first_business_index + index: item
                    for index, item in enumerate(business_messages)
                }
                inbound_content: dict[str, Any] = {"text": sanitized_text}
                if buffered_media_items:
                    inbound_content["media"] = [
                        {
                            key: item[key]
                            for key in ("kind", "provider_type", "is_pdf")
                            if key in item
                        }
                        for item in buffered_media_items
                    ]
                inbound = MessageInput(
                    id=business_run.inbound_message_id if business_run is not None else None,
                    role="user",
                    content=inbound_content,
                    external_message_id=(
                        command.external_message_id if not buffered_sibling_ids else None
                    ),
                )
                guarded_dialog = await db.get(DialogSession, context.session_id)
                outbound = tuple(
                    MessageInput(
                        id=business_by_index.get(index, {}).get("id"),
                        trusted_business_text=index in business_by_index,
                        role="assistant",
                        content={
                            **{
                                key: value
                                for key, value in business_by_index.get(index, {}).items()
                                if key in {"source", "proposal_id", "revision"}
                            },
                            "text": text,
                            "dialog_context": {
                                "generation": guarded_dialog.reopen_count,
                                "release_id": context.release_id,
                                **(
                                    {
                                        "cursor_id": event.normalized_event["customer_pending"][
                                            "root_id"
                                        ]
                                    }
                                    if event.normalized_event.get("customer_pending")
                                    else {}
                                ),
                            },
                        },
                    )
                    for index, text in enumerate(result.outbound_texts)
                )
                outbox_items: list[OutboundIntent] = []
                available_at = datetime.now(UTC)
                for index, text in enumerate(result.outbound_texts):
                    outbox_items.append(
                        OutboundIntent(
                            payload={
                                "text": text,
                                **(
                                    {
                                        "lead_confirmation": {
                                            "proposal_id": business_by_index[index]["proposal_id"],
                                            "revision": business_by_index[index]["revision"],
                                        }
                                    }
                                    if business_by_index.get(index, {}).get("source")
                                    == "lead_confirmation"
                                    else {}
                                ),
                            },
                            idempotency_key=(
                                f"inbox-reply:{inbox_event_id}"
                                if len(result.outbound_texts) == 1
                                else f"inbox-reply:{inbox_event_id}:{index}"
                            ),
                            correlation_id=event.correlation_id,
                            available_at=available_at,
                        )
                    )
                    available_at += timedelta(
                        seconds=outbound_delay_seconds(
                            dialog_settings.outbound_splitting,
                            text=text,
                            seed=f"{inbox_event_id}:{index}",
                        )
                    )
                outbox = tuple(outbox_items)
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
                            dialog_settings.operator.handoff.accept_timeout_seconds
                        ),
                        operator_search_window_minutes=(
                            dialog_settings.operator.handoff.search_window_minutes
                        ),
                        after_missed_action=dialog_settings.operator.handoff.after_missed_action,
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
                committed_turn = await commit_turn(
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
                await persist_buyer_business_run(db, run=business_run, turn=committed_turn)
                event.status = "processed"
                event.processed_at = datetime.now(UTC)
                event.last_error = "customer_limit_exceeded" if customer_limit_exceeded else None
                if event.normalized_event.get("customer_pending"):
                    dialog = await db.get(DialogSession, context.session_id)
                    root = pending_root
                    root.normalized_event = {
                        **root.normalized_event,
                        "customer_cursor": customer_pending_context(dialog),
                    }
                    await enqueue_customer_pending_event(db, dialog=dialog)
                if buffered_sibling_ids:
                    await db.execute(
                        update(InboxEvent)
                        .where(
                            InboxEvent.id.in_(buffered_sibling_ids),
                            InboxEvent.project_id == context.project_id,
                            InboxEvent.channel_id == command.channel_id,
                            InboxEvent.normalized_event["external_chat_id"].as_string()
                            == command.external_chat_id,
                            InboxEvent.normalized_event["customer_id"].as_string()
                            == command.customer_id,
                            InboxEvent.status == "queued",
                        )
                        .values(
                            status="processed",
                            processed_at=event.processed_at,
                            last_error=event.last_error,
                        )
                    )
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
    max_age_seconds: int | None = None,
) -> tuple[dict[str, object], ...]:
    if limit == 0:
        return ()
    history_query = select(ChatMessage).where(
        ChatMessage.session_id == session_id,
        func.coalesce(ChatMessage.content["source"].as_string(), "").not_in(
            [
                "customer_collection",
                "business_options",
                "lead_confirmation",
                "lead_preview",
                "lead_confirmation_answer",
                "lead_confirmation_result",
            ]
        ),
    )
    if max_age_seconds is not None:
        history_query = history_query.where(
            ChatMessage.created_at >= datetime.now(UTC) - timedelta(seconds=max_age_seconds)
        )
    rows = (
        await db.scalars(
            history_query.order_by(ChatMessage.created_at.desc(), ChatMessage.id.desc()).limit(
                limit
            )
        )
    ).all()
    history = []
    for message in reversed(rows):
        if message.role not in {"user", "assistant"}:
            continue
        if not isinstance(message.content, dict):
            raise ValueError(f"Chat message {message.id!r} content must be an object")
        projected = project_ai_history([{"role": message.role, "content": message.content}])
        if not projected:
            continue
        text_content = projected[0]["content"].get("text")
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
    dialog_settings: dict[str, object],
    correlation_id: str,
    lease_seconds: int,
    customer_collection_ready: bool = True,
    customer_collection_skipped: bool = False,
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
                variables=project_ai_variables(getattr(context, "variables", {})),
                customer_collection_ready=customer_collection_ready,
                customer_collection_skipped=customer_collection_skipped,
                project_currency=project_currency,
                dialog_settings=dialog_settings,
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


def _snapshot_has_buyer_llm(value):
    if isinstance(value, dict):
        return value.get("type") == "llm" or any(
            _snapshot_has_buyer_llm(item) for item in value.values()
        )
    if isinstance(value, list):
        return any(_snapshot_has_buyer_llm(item) for item in value)
    return False
