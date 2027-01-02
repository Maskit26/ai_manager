from __future__ import annotations

import hashlib
import json
from typing import Any
from uuid import uuid4

from fastapi import APIRouter, Header, HTTPException, status
from pydantic import BaseModel, ConfigDict
from sqlalchemy import select

from ai_seller_core.api.dependencies import DatabaseSession
from ai_seller_core.core.webhook_secrets import verify_webhook_secret
from ai_seller_core.jobs.inbox import ingest_channel_event
from ai_seller_core.persistence.models import Channel

_MAX_WEBHOOK_SECRET_HEADER = "X-Max-Bot-Api-Secret"

router = APIRouter(tags=["webhooks"])


class MaxWebhookUpdate(BaseModel):
    model_config = ConfigDict(extra="allow")

    update_type: str
    timestamp: int
    message: dict[str, Any] | None = None
    callback: dict[str, Any] | None = None


def _provider_event_id(update: MaxWebhookUpdate) -> str:
    canonical_update = json.dumps(
        update.model_dump(mode="json"),
        ensure_ascii=False,
        sort_keys=True,
        separators=(",", ":"),
    )
    digest = hashlib.sha256(canonical_update.encode("utf-8")).hexdigest()
    return f"max:{digest}"


def _required_object(value: object, field_name: str) -> dict[str, Any]:
    if not isinstance(value, dict):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Invalid MAX update: {field_name} must be an object",
        )
    return value


def _required_string(values: dict[str, Any], key: str, field_name: str) -> str:
    value = values.get(key)
    if not isinstance(value, str) or not value:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Invalid MAX update: {field_name} must be a non-empty string",
        )
    return value


def _required_integer(values: dict[str, Any], key: str, field_name: str) -> int:
    value = values.get(key)
    if isinstance(value, bool) or not isinstance(value, int):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail=f"Invalid MAX update: {field_name} must be an integer",
        )
    return value


def _ignored_update(update: MaxWebhookUpdate, reason: str) -> tuple[str, dict[str, Any], bool]:
    return (
        "max_ignored",
        {
            "update_type": update.update_type,
            "timestamp": update.timestamp,
            "ignored_reason": reason,
        },
        True,
    )


def _normalize_media_attachments(body: dict[str, Any]) -> list[dict[str, Any]]:
    attachments = body.get("attachments")
    if attachments is None:
        return []
    if not isinstance(attachments, list):
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Invalid MAX update: message.body.attachments must be an array",
        )

    kind_by_type = {
        "audio": "audio",
        "file": "file",
        "image": "image",
        "photo": "image",
        "video": "video",
    }
    media: list[dict[str, Any]] = []
    for index, value in enumerate(attachments):
        attachment = _required_object(
            value,
            f"message.body.attachments[{index}]",
        )
        attachment_type = _required_string(
            attachment,
            "type",
            f"message.body.attachments[{index}].type",
        )
        payload_value = attachment.get("payload")
        if payload_value is not None:
            _required_object(
                payload_value,
                f"message.body.attachments[{index}].payload",
            )
        item: dict[str, Any] = {
            "kind": kind_by_type.get(attachment_type, "other"),
            "provider_type": attachment_type,
        }
        filename = attachment.get("filename")
        if isinstance(filename, str) and filename:
            item["is_pdf"] = filename.casefold().endswith(".pdf")
        media.append(item)
    return media


def _normalize_update(update: MaxWebhookUpdate) -> tuple[str, dict[str, Any], bool]:
    if update.update_type == "message_created":
        message = _required_object(update.message, "message")
        sender_value = message.get("sender")
        if sender_value is None:
            return _ignored_update(update, "sender_unavailable")
        sender = _required_object(sender_value, "message.sender")
        sender_id = _required_integer(sender, "user_id", "message.sender.user_id")

        recipient = _required_object(message.get("recipient"), "message.recipient")
        chat_id = _required_integer(
            recipient,
            "chat_id",
            "message.recipient.chat_id",
        )
        chat_type = _required_string(
            recipient,
            "chat_type",
            "message.recipient.chat_type",
        )

        body_value = message.get("body")
        if body_value is None:
            return _ignored_update(update, "message_body_unavailable")
        body = _required_object(body_value, "message.body")
        message_id = _required_string(body, "mid", "message.body.mid")
        text = body.get("text")
        if text is not None and not isinstance(text, str):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Invalid MAX update: message.body.text must be a string",
            )
        media = _normalize_media_attachments(body)
        normalized_event = {
            "customer_id": f"max:{sender_id}",
            "external_chat_id": f"max:{chat_type}:{chat_id}",
            "external_message_id": message_id,
            "text": text or "",
            "media": media,
            "update_type": update.update_type,
            "timestamp": update.timestamp,
        }
        link = message.get("link")
        if isinstance(link, dict) and link.get("type") == "reply":
            linked_message = _required_object(link.get("message"), "message.link.message")
            normalized_event["reply_to_message_id"] = _required_string(
                linked_message, "mid", "message.link.message.mid"
            )
        if isinstance(link, dict) and link.get("type") == "forward":
            normalized_event["is_forwarded"] = True
        if not text and not media:
            return "max_ignored", normalized_event, True
        return "message", normalized_event, False

    if update.update_type == "message_callback":
        callback = _required_object(update.callback, "callback")
        callback_id = _required_string(
            callback,
            "callback_id",
            "callback.callback_id",
        )
        _required_integer(callback, "timestamp", "callback.timestamp")
        callback_user = _required_object(callback.get("user"), "callback.user")
        user_id = _required_integer(
            callback_user,
            "user_id",
            "callback.user.user_id",
        )
        payload = callback.get("payload")
        if payload is not None and not isinstance(payload, str):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Invalid MAX update: callback.payload must be a string",
            )

        if update.message is None:
            return _ignored_update(update, "callback_message_unavailable")
        message = update.message
        recipient = _required_object(message.get("recipient"), "message.recipient")
        chat_id = _required_integer(
            recipient,
            "chat_id",
            "message.recipient.chat_id",
        )
        chat_type = _required_string(
            recipient,
            "chat_type",
            "message.recipient.chat_type",
        )
        normalized_event = {
            "customer_id": f"max:{user_id}",
            "external_chat_id": f"max:{chat_type}:{chat_id}",
            "external_message_id": callback_id,
            "text": payload or "",
            "update_type": update.update_type,
            "timestamp": update.timestamp,
        }
        callback_body = message.get("body")
        if isinstance(callback_body, dict) and isinstance(callback_body.get("mid"), str):
            normalized_event["reply_to_message_id"] = callback_body["mid"]
        if not payload:
            return "max_ignored", normalized_event, True
        return "callback", normalized_event, False

    return _ignored_update(update, "unsupported_update_type")


@router.post(
    "/webhooks/max/{project_id}/{channel_id}",
    status_code=status.HTTP_200_OK,
    summary="Принять webhook от MAX",
    description=(
        "Принимает обновление от MAX для канала проекта. "
        "Вход: `project_id` и `channel_id` в пути, JSON обновления и заголовок "
        "`X-Max-Bot-Api-Secret`; JWT не требуется. Проверяет секрет, "
        "нормализует обновление и сохраняет его в Inbox с дедупликацией. "
        "Ответ 200: `ok`, `event_id`, `duplicate`, `ignored`."
    ),
)
async def receive_max_webhook(
    project_id: str,
    channel_id: str,
    update: MaxWebhookUpdate,
    session: DatabaseSession,
    x_max_bot_api_secret: str | None = Header(
        default=None,
        alias=_MAX_WEBHOOK_SECRET_HEADER,
    ),
) -> dict[str, Any]:
    if x_max_bot_api_secret is None:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid webhook secret",
        )

    provider_event_id = _provider_event_id(update)
    async with session.begin():
        channel = await session.scalar(
            select(Channel).where(
                Channel.project_id == project_id,
                Channel.channel_id == channel_id,
            )
        )
        if channel is None:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid webhook secret",
            )
        if channel.webhook_secret_hash is None or not verify_webhook_secret(
            x_max_bot_api_secret,
            channel.webhook_secret_hash,
        ):
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid webhook secret",
            )

        event_type, normalized_event, ignored = _normalize_update(update)
        result = await ingest_channel_event(
            session,
            project_id=project_id,
            channel_id=channel_id,
            provider_event_id=provider_event_id,
            event_type=event_type,
            normalized_event=normalized_event,
            correlation_id=str(uuid4()),
        )

    return {
        "ok": True,
        "event_id": result.event_id,
        "duplicate": result.duplicate,
        "ignored": ignored,
    }
