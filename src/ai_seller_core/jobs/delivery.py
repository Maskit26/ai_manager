import logging
from collections.abc import Awaitable, Callable, Mapping
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence.application_models import Escalation
from ai_seller_core.persistence.escalation_service import (
    OPERATOR_REPLY_IDLE_TIMEOUT_SECONDS,
)
from ai_seller_core.persistence.models import (
    ChatMessage,
    DialogSession,
    OutboxMessage,
)


class ChannelSender(Protocol):
    async def send(
        self,
        *,
        project_id: str,
        channel_id: str,
        destination: str,
        payload: dict[str, Any],
        idempotency_key: str,
    ) -> str: ...


class ChannelSenderRegistry:
    def __init__(self, senders: Mapping[str, ChannelSender]) -> None:
        self._senders = dict(senders)

    async def send(
        self,
        *,
        project_id: str,
        channel_id: str,
        destination: str,
        payload: dict[str, Any],
        idempotency_key: str,
    ) -> str:
        provider, separator, _ = channel_id.partition(":")
        sender = self._senders.get(provider) if separator else None
        if sender is None:
            raise DeliveryPermanentError(
                f"No channel sender is registered for provider {provider!r}"
            )
        if "actions" in payload and getattr(sender, "supports_actions", False) is not True:
            # Text-only adapters keep the explicit command printed in the text.
            payload = {key: value for key, value in payload.items() if key != "actions"}
        return await sender.send(
            project_id=project_id,
            channel_id=channel_id,
            destination=destination,
            payload=payload,
            idempotency_key=idempotency_key,
        )


class DeliveryPolicy(Protocol):
    async def may_send(
        self,
        *,
        session: AsyncSession,
        message: OutboxMessage,
        dialog: DialogSession,
    ) -> bool: ...


class DeliveryUnknownError(Exception):
    """The remote side may have accepted the request; unsafe retries are forbidden."""


class DeliveryRetryableError(Exception):
    """The remote side is known not to have accepted the request."""


class DeliveryPermanentError(Exception):
    """The request cannot be delivered without changing its data or configuration."""


def _max_delivery_destination(
    external_chat_id: str, customer_id: str, *, channel_provider: str = "max"
) -> str:
    if channel_provider != "max":
        return external_chat_id
    provider, separator, remainder = external_chat_id.partition(":")
    chat_type, type_separator, _ = remainder.partition(":")
    if provider != "max" or not separator or not type_separator or chat_type != "dialog":
        return external_chat_id

    customer_provider, customer_separator, user_id = customer_id.partition(":")
    if customer_provider != "max" or not customer_separator or not user_id:
        raise DeliveryPermanentError("MAX personal dialog is missing a valid customer user ID")
    return f"max:dialog:{user_id}"


class ActiveDialogDeliveryPolicy:
    async def may_send(
        self,
        *,
        session: AsyncSession,
        message: OutboxMessage,
        dialog: DialogSession,
    ) -> bool:
        return message.project_id == dialog.project_id and message.channel_id == dialog.channel_id


class OutboxDelivery:
    def __init__(
        self,
        *,
        sender: ChannelSender,
        policy: DeliveryPolicy,
        session_factory: Callable[[], AsyncSession],
    ) -> None:
        self.sender = sender
        self.policy = policy
        self.session_factory = session_factory

    async def deliver(self, payload: dict[str, Any]) -> None:
        project_id = payload.get("project_id")
        outbox_id = payload.get("outbox_id")
        if not isinstance(project_id, str) or not isinstance(outbox_id, str):
            raise ValueError("Malformed outbox delivery job")

        async with self.session_factory() as session, session.begin():
            message = await session.scalar(
                select(OutboxMessage)
                .where(
                    OutboxMessage.project_id == project_id,
                    OutboxMessage.id == outbox_id,
                )
                .with_for_update()
            )
            if message is None:
                raise LookupError(f"Outbox message {outbox_id!r} does not exist")
            if message.status == "sending":
                await self._record_status(
                    session,
                    message,
                    "delivery_unknown",
                    "A previous delivery attempt ended while sending; MAX may have accepted it",
                )
                return
            if message.status in {
                "cancelled",
                "delivered",
                "sent",
                "delivery_unknown",
                "failed",
                "expired",
                "held",
            }:
                return
            if message.deadline_at is not None and message.deadline_at <= datetime.now(UTC):
                await self._record_status(
                    session,
                    message,
                    "expired",
                    "Delivery deadline has passed",
                )
                return
            dialog = await session.scalar(
                select(DialogSession)
                .where(
                    DialogSession.project_id == project_id,
                    DialogSession.channel_id == message.channel_id,
                    DialogSession.id == message.session_id,
                )
                .with_for_update()
            )
            if dialog is None or dialog.state != "active":
                await self._record_status(
                    session,
                    message,
                    "held",
                    "Dialog session is missing or not active",
                )
                return
            chat_message = (
                await session.get(ChatMessage, message.chat_message_id)
                if message.chat_message_id
                else None
            )
            content = chat_message.content if chat_message is not None else {}
            guard = content.get("dialog_context")
            stale = isinstance(guard, dict) and (
                guard.get("generation") != dialog.reopen_count
                or guard.get("release_id") != dialog.release_id
                or "version" in guard
                and guard["version"] != dialog.version
            )
            if isinstance(guard, dict) and guard.get("cursor_id"):
                from ai_seller_core.persistence.customer_service import customer_pending_context
                from ai_seller_core.persistence.models import InboxEvent

                root = await session.get(InboxEvent, guard["cursor_id"])
                stale = stale or (
                    root is None
                    or root.project_id != project_id
                    or root.session_id != dialog.id
                    or root.normalized_event.get("customer_cursor")
                    != customer_pending_context(dialog)
                )
            if stale:
                await self._record_status(session, message, "held", "Dialog context has changed")
                return
            if content.get("source") == "customer_collection" and content.get("collection_id"):
                from ai_seller_core.persistence.catalog_models import CustomerContactCollection

                collection = await session.get(
                    CustomerContactCollection, content.get("collection_id")
                )
                if (
                    content.get("dialog_generation") != dialog.reopen_count
                    or content.get("dialog_version", dialog.version) != dialog.version
                    or collection is None
                    or collection.status in {"completed", "skipped"}
                    or content.get("revision") != collection.revision
                ):
                    await self._record_status(
                        session, message, "held", "Collection question is no longer current"
                    )
                    return
            if not await self.policy.may_send(
                session=session,
                message=message,
                dialog=dialog,
            ):
                await self._record_status(
                    session,
                    message,
                    "held",
                    "Delivery policy blocked the message",
                )
                return

            channel_id = message.channel_id
            try:
                destination = _max_delivery_destination(
                    dialog.external_chat_id,
                    dialog.customer_id,
                    channel_provider=channel_id.partition(":")[0],
                )
            except DeliveryPermanentError as error:
                await self._record_status(
                    session,
                    message,
                    "failed",
                    str(error),
                )
                return
            body = dict(message.payload)
            if content.get("source") in {"lead_confirmation", "lead_preview"}:
                from ai_seller_core.persistence.customer_service import lead_proposal_delivery

                actions = await lead_proposal_delivery(session, dialog=dialog, content=content)
                if actions is None:
                    await self._record_status(
                        session, message, "held", "Proposal is no longer current"
                    )
                    return
                if content.get("source") == "lead_confirmation":
                    from ai_seller_core.persistence.application_models import LeadProposal
                    from ai_seller_core.persistence.customer_service import lead_preview_complete

                    proposal = await session.get(LeadProposal, content["proposal_id"])
                    if not await lead_preview_complete(session, proposal=proposal):
                        raise DeliveryRetryableError("Earlier proposal preview is pending")
                    body["actions"] = actions
                body.pop("lead_confirmation", None)
            key = message.idempotency_key
            session_id = message.session_id
            message.attempts += 1
            await self._record_status(session, message, "sending")

        try:
            remote_id = await self.sender.send(
                project_id=project_id,
                channel_id=channel_id,
                destination=destination,
                payload=body,
                idempotency_key=key,
            )
        except DeliveryUnknownError as error:
            logging.getLogger(__name__).warning(
                "MAX delivery outcome is unknown",
                extra={
                    "outbox_id": outbox_id,
                    "status": "delivery_unknown",
                    "error_type": type(error).__name__,
                },
            )
            await self._set_status(
                project_id,
                outbox_id,
                session_id,
                "delivery_unknown",
                str(error),
            )
            return
        except DeliveryPermanentError as error:
            logging.getLogger(__name__).warning(
                "MAX delivery failed permanently",
                extra={
                    "outbox_id": outbox_id,
                    "status": "failed",
                    "error_type": type(error).__name__,
                },
            )
            await self._set_status(
                project_id,
                outbox_id,
                session_id,
                "failed",
                str(error),
            )
            return
        except Exception as error:
            logging.getLogger(__name__).warning(
                "MAX delivery attempt will be retried",
                extra={
                    "outbox_id": outbox_id,
                    "status": "retrying",
                    "error_type": type(error).__name__,
                },
            )
            await self._set_status(
                project_id,
                outbox_id,
                session_id,
                "retrying",
                str(error),
            )
            raise
        await self._set_status(
            project_id,
            outbox_id,
            session_id,
            "delivered",
            remote_id=remote_id,
        )

    async def _set_status(
        self,
        project_id: str,
        outbox_id: str,
        session_id: str,
        status: str,
        error: str | None = None,
        remote_id: str | None = None,
    ) -> None:
        async with self.session_factory() as session, session.begin():
            message = await session.scalar(
                select(OutboxMessage)
                .where(
                    OutboxMessage.project_id == project_id,
                    OutboxMessage.id == outbox_id,
                )
                .with_for_update()
            )
            if message is None:
                raise LookupError(f"Outbox message {outbox_id!r} does not exist")
            await self._record_status(
                session,
                message,
                status,
                error,
                remote_id,
                session_id=session_id,
            )
            if status != "delivered" or message.chat_message_id is None:
                return

            chat_message = await session.scalar(
                select(ChatMessage).where(
                    ChatMessage.id == message.chat_message_id,
                    ChatMessage.project_id == project_id,
                    ChatMessage.session_id == session_id,
                    ChatMessage.role == "operator",
                )
            )
            if chat_message is None:
                return

            escalation = await session.scalar(
                select(Escalation)
                .where(
                    Escalation.project_id == project_id,
                    Escalation.session_id == session_id,
                    Escalation.status.in_(("open", "searching", "missed")),
                    Escalation.assignee_membership_id.is_not(None),
                )
                .with_for_update()
            )
            if escalation is None:
                return

            await enqueue_job(
                session,
                project_id=project_id,
                queue="inbound_dialog",
                kind="close_escalation_after_operator_idle",
                payload={
                    "account_id": escalation.account_id,
                    "dialog_id": session_id,
                    "escalation_id": escalation.id,
                    "operator_message_id": chat_message.id,
                    "assignee_membership_id": escalation.assignee_membership_id,
                },
                idempotency_key=f"escalation-operator-idle:{escalation.id}:{chat_message.id}",
                correlation_id=chat_message.id,
                available_at=datetime.now(UTC)
                + timedelta(seconds=OPERATOR_REPLY_IDLE_TIMEOUT_SECONDS),
            )

    @staticmethod
    async def _record_status(
        session: AsyncSession,
        message: OutboxMessage,
        status: str,
        error: str | None = None,
        remote_id: str | None = None,
        *,
        session_id: str | None = None,
    ) -> None:
        message.status = status
        log_extra = {"outbox_id": message.id, "status": status}
        logging.getLogger(__name__).debug(
            "Outbox delivery status recorded",
            extra=log_extra,
        )
        message.last_error = error[:2000] if error else None
        if remote_id is not None:
            message.remote_message_id = remote_id

        chat_status = {
            "sending": "sending",
            "retrying": "retrying",
            "delivered": "sent",
            "sent": "sent",
            "delivery_unknown": "delivery_unknown",
            "failed": "failed",
            "expired": "failed",
            "held": "failed",
        }.get(status)
        if chat_status is None or message.chat_message_id is None:
            return

        chat_message = await session.scalar(
            select(ChatMessage).where(
                ChatMessage.project_id == message.project_id,
                ChatMessage.session_id == (session_id or message.session_id),
                ChatMessage.id == message.chat_message_id,
            )
        )
        if chat_message is None:
            raise LookupError(f"Chat message {message.chat_message_id!r} does not exist")
        chat_message.delivery_status = chat_status
        if status in {"delivered", "sent"}:
            from ai_seller_core.persistence.customer_service import record_lead_question_delivery

            dialog = await session.get(DialogSession, session_id or message.session_id)
            if dialog is not None:
                await record_lead_question_delivery(
                    session, dialog=dialog, message=chat_message, transport="channel"
                )


def build_outbox_delivery_handler(
    *,
    sender: ChannelSender,
    session_factory: Callable[[], AsyncSession],
) -> Callable[[dict[str, Any]], Awaitable[None]]:
    delivery = OutboxDelivery(
        sender=sender,
        policy=ActiveDialogDeliveryPolicy(),
        session_factory=session_factory,
    )

    async def handle(payload: dict[str, Any]) -> None:
        await delivery.deliver(payload)

    return handle
