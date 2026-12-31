from collections.abc import Callable
from typing import Any

import httpx
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.core.secret_store import (
    SecretDecryptionError,
    SecretEncryptionNotConfigured,
    decrypt_secret,
)
from ai_seller_core.jobs.delivery import (
    DeliveryPermanentError,
    DeliveryRetryableError,
    DeliveryUnknownError,
)
from ai_seller_core.persistence.models import Channel, Project, TenantSecret
from ai_seller_core.persistence.tenant_secret_service import decode_tenant_secret_values


class MaxChannelSender:
    supports_actions = True

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        session_factory: Callable[[], AsyncSession],
    ) -> None:
        self.client = client
        self.session_factory = session_factory

    async def send(
        self,
        *,
        project_id: str,
        channel_id: str,
        destination: str,
        payload: dict[str, Any],
        idempotency_key: str,
    ) -> str:
        del idempotency_key
        if not channel_id.startswith("max:"):
            raise DeliveryPermanentError("Outbox channel is not a MAX channel")

        params = self._destination_params(destination)
        async with self.session_factory() as session:
            channel = await session.scalar(
                select(Channel).where(
                    Channel.project_id == project_id,
                    Channel.channel_id == channel_id,
                )
            )
            secret = None
            if channel is not None and channel.credential_secret_id is not None:
                account_id = await session.scalar(
                    select(Project.account_id).where(Project.id == project_id)
                )
                if account_id is not None:
                    secret = await session.scalar(
                        select(TenantSecret).where(
                            TenantSecret.id == channel.credential_secret_id,
                            TenantSecret.account_id == account_id,
                            TenantSecret.provider == "max",
                        )
                    )
        if channel is None or channel.provider != "max":
            raise DeliveryPermanentError("MAX channel credentials are missing")

        if channel.credential_secret_id is not None:
            if secret is None:
                raise DeliveryPermanentError("MAX channel vault credentials are missing")
            try:
                credentials = decode_tenant_secret_values(secret)
            except (
                SecretDecryptionError,
                SecretEncryptionNotConfigured,
                ValueError,
            ) as error:
                raise DeliveryPermanentError(
                    "MAX channel access token cannot be decrypted"
                ) from error
            token = credentials.get("bot_access_token") or credentials.get("value")
        else:
            if not channel.max_bot_access_token_encrypted:
                raise DeliveryPermanentError("MAX channel credentials are missing")
            try:
                token = decrypt_secret(
                    channel.max_bot_access_token_encrypted,
                    context=(f"channel:{project_id}:{channel_id}:max-bot-access-token"),
                )
            except (SecretDecryptionError, SecretEncryptionNotConfigured) as error:
                raise DeliveryPermanentError(
                    "MAX channel access token cannot be decrypted"
                ) from error
        if not token:
            raise DeliveryPermanentError("MAX channel access token is empty")

        try:
            response = await self.client.post(
                "/messages",
                params=params,
                headers={"Authorization": token},
                json=self._render_payload(payload),
            )
        except (httpx.ConnectTimeout, httpx.ConnectError, httpx.PoolTimeout) as error:
            raise DeliveryRetryableError(
                "Unable to connect to MAX before sending the message"
            ) from error
        except (httpx.TimeoutException, httpx.TransportError) as error:
            raise DeliveryUnknownError(
                "MAX response was interrupted; the message may have been accepted"
            ) from error

        if response.status_code == 429:
            raise DeliveryRetryableError("MAX rate limit rejected the message")
        if response.status_code == 408 or response.status_code >= 500:
            raise DeliveryUnknownError(
                f"MAX returned HTTP {response.status_code}; delivery is uncertain"
            )
        if not 200 <= response.status_code < 300:
            raise DeliveryPermanentError(
                f"MAX rejected the message with HTTP {response.status_code}"
            )

        try:
            result = response.json()
        except ValueError as error:
            raise DeliveryUnknownError(
                "MAX accepted the request but returned an unreadable response"
            ) from error
        if not isinstance(result, dict):
            raise DeliveryUnknownError("MAX accepted the request but returned an invalid response")

        remote_id = self._remote_message_id(result)
        if remote_id is None:
            raise DeliveryUnknownError("MAX accepted the request but returned no message ID")
        return remote_id

    @staticmethod
    def _render_payload(payload: dict[str, Any]) -> dict[str, Any]:
        body = dict(payload)
        actions = body.pop("actions", None)
        if actions is None:
            return body
        if not isinstance(actions, list) or any(
            not isinstance(action, dict)
            or any(
                not isinstance(action.get(key), str) or not action[key]
                for key in ("id", "label", "payload")
            )
            for action in actions
        ):
            raise DeliveryPermanentError("Channel actions are invalid")
        if actions:
            attachments = body.get("attachments", [])
            if not isinstance(attachments, list):
                raise DeliveryPermanentError("Channel attachments are invalid")
            buttons = [
                {"type": "callback", "text": action["label"], "payload": action["payload"]}
                for action in actions
            ]
            body["attachments"] = [
                *attachments,
                {"type": "inline_keyboard", "payload": {"buttons": [buttons]}},
            ]
        return body

    @staticmethod
    def _destination_params(destination: str) -> dict[str, str]:
        provider, separator, target = destination.partition(":")
        chat_type, separator, recipient_id = target.partition(":")
        if (
            provider != "max"
            or not separator
            or chat_type not in {"dialog", "chat", "channel"}
            or not recipient_id.isascii()
            or not recipient_id.isdecimal()
        ):
            raise DeliveryPermanentError("MAX destination is invalid")

        max_id = int(recipient_id)
        if max_id < 1 or max_id > 2**63 - 1:
            raise DeliveryPermanentError("MAX destination ID is out of range")
        parameter = "user_id" if chat_type == "dialog" else "chat_id"
        return {parameter: str(max_id)}

    @staticmethod
    def _remote_message_id(result: dict[str, Any]) -> str | None:
        message = result.get("message")
        if not isinstance(message, dict):
            return None

        message_id = message.get("mid")
        if message_id is None:
            body = message.get("body")
            if isinstance(body, dict):
                message_id = body.get("mid")
        if isinstance(message_id, str) and message_id:
            return message_id
        return None
