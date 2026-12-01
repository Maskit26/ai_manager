from __future__ import annotations

import hashlib
import secrets
from datetime import UTC, datetime
from typing import Any
from urllib.parse import quote

import httpx
from fastapi import APIRouter, HTTPException, Request, status
from pydantic import BaseModel, ConfigDict, SecretStr, ValidationError, field_validator
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert

from ai_seller_core.api.dependencies import (
    DatabaseSession,
    IdempotencyKey,
    MaxApiClient,
    ProjectManager,
)
from ai_seller_core.core.config import get_settings
from ai_seller_core.core.secret_store import (
    SecretDecryptionError,
    SecretEncryptionNotConfigured,
    decrypt_secret,
    encrypt_secret,
)
from ai_seller_core.core.webhook_secrets import (
    hash_webhook_secret,
    verify_webhook_secret,
)
from ai_seller_core.persistence.access_policy import ProjectPermission
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.idempotency_service import (
    execute_idempotently,
    get_idempotent_response,
)
from ai_seller_core.persistence.models import Channel

router = APIRouter(tags=["channels"])


class MaxChannelConnectRequest(BaseModel):
    bot_access_token: SecretStr

    @field_validator("bot_access_token")
    @classmethod
    def validate_bot_access_token(cls, value: SecretStr) -> SecretStr:
        if not value.get_secret_value().strip():
            raise ValueError("MAX bot access token must not be empty")
        return value


class MaxBotInfo(BaseModel):
    model_config = ConfigDict(extra="ignore")

    user_id: int
    is_bot: bool
    name: str | None = None
    first_name: str | None = None
    username: str | None = None


class MaxChannelConnectResponse(BaseModel):
    project_id: str
    channel_id: str
    bot_id: str
    bot_name: str | None
    bot_username: str | None
    webhook_url: str
    connected: bool


async def _get_max_bot_info(
    client: httpx.AsyncClient,
    access_token: str,
) -> MaxBotInfo:
    try:
        response = await client.get(
            "/me",
            headers={"Authorization": access_token},
        )
    except httpx.RequestError as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="Could not reach the MAX API",
        ) from exc

    if response.status_code == status.HTTP_401_UNAUTHORIZED:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="MAX rejected the bot access token",
        )
    if response.status_code != status.HTTP_200_OK:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="MAX bot verification failed",
        )

    try:
        bot_info = MaxBotInfo.model_validate(response.json())
    except (ValueError, ValidationError) as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="MAX returned an invalid bot profile",
        ) from exc
    if not bot_info.is_bot:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="The supplied MAX token does not belong to a bot",
        )
    return bot_info


async def _register_max_webhook(
    client: httpx.AsyncClient,
    *,
    access_token: str,
    webhook_url: str,
    webhook_secret: str,
) -> None:
    try:
        response = await client.post(
            "/subscriptions",
            headers={"Authorization": access_token},
            json={
                "url": webhook_url,
                "update_types": ["message_created", "message_callback"],
                "secret": webhook_secret,
            },
        )
    except httpx.RequestError as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="Could not register the webhook with MAX; retry the connection",
        ) from exc

    if response.status_code == status.HTTP_401_UNAUTHORIZED:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="MAX rejected the bot access token",
        )
    if response.status_code != status.HTTP_200_OK:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="MAX rejected the webhook subscription",
        )

    try:
        result = response.json()
    except ValueError as exc:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="MAX returned an invalid subscription response",
        ) from exc
    if not isinstance(result, dict) or result.get("success") is not True:
        raise HTTPException(
            status_code=status.HTTP_502_BAD_GATEWAY,
            detail="MAX did not confirm the webhook subscription",
        )


@router.post(
    "/projects/{project_id}/channels/max/connect",
    response_model=MaxChannelConnectResponse,
    status_code=status.HTTP_200_OK,
    summary="Connect MAX channel to project",
    description=(
        "Подключает бота MAX как канал проекта и регистрирует вебхук. "
        "Вход: `project_id` в пути, JSON `bot_access_token`, Bearer JWT "
        "с правом `MANAGE` и scope `projects:write`, заголовок `Idempotency-Key`. "
        "Ответ 200: `project_id`, `channel_id`, `bot_id`, `bot_name`, "
        "`bot_username`, `webhook_url`, `connected`."
    ),
)
async def connect_max_channel(
    project_id: str,
    body: MaxChannelConnectRequest,
    request: Request,
    session: DatabaseSession,
    principal: ProjectManager,
    idempotency_key: IdempotencyKey,
    max_api_client: MaxApiClient,
) -> MaxChannelConnectResponse:
    access_token = body.bot_access_token.get_secret_value()
    idempotency_scope = f"account:{principal.account_id}"
    idempotency_operation = "channels.max.connect"
    request_data = {
        "project_id": project_id,
        "bot_access_token_sha256": hashlib.sha256(
            access_token.encode("utf-8")
        ).hexdigest(),
    }
    async with session.begin():
        await require_project_access(
            session,
            principal,
            project_id,
            permission=ProjectPermission.MANAGE,
            required_scopes=("projects:write",),
        )
        cached_response = await get_idempotent_response(
            session,
            scope=idempotency_scope,
            operation=idempotency_operation,
            key=idempotency_key,
            request_data=request_data,
        )
    if cached_response is not None:
        return MaxChannelConnectResponse.model_validate(cached_response)

    settings = getattr(request.app.state, "settings", None) or get_settings()
    if settings.public_api_base_url is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="PUBLIC_API_BASE_URL must be configured before connecting MAX",
        )
    if settings.secret_encryption_key is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="SECRET_ENCRYPTION_KEY must be configured before connecting MAX",
        )

    bot_info = await _get_max_bot_info(max_api_client, access_token)
    bot_id = str(bot_info.user_id)
    channel_id = f"max:{bot_id}"
    webhook_url = (
        f"{str(settings.public_api_base_url).rstrip('/')}/api/v1/webhooks/max/"
        f"{quote(project_id, safe='')}/{quote(channel_id, safe='')}"
    )
    token_context = f"channel:{project_id}:{channel_id}:max-bot-access-token"
    secret_context = f"channel:{project_id}:{channel_id}:max-webhook-secret"
    new_webhook_secret = secrets.token_urlsafe(32)

    try:
        encrypted_access_token = encrypt_secret(
            access_token,
            context=token_context,
        )
        encrypted_new_webhook_secret = encrypt_secret(
            new_webhook_secret,
            context=secret_context,
        )
    except SecretEncryptionNotConfigured as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="SECRET_ENCRYPTION_KEY must be configured before connecting MAX",
        ) from exc

    channel_insert = (
        pg_insert(Channel)
        .values(
            project_id=project_id,
            channel_id=channel_id,
            max_bot_id=bot_id,
            max_bot_access_token_encrypted=encrypted_access_token,
            max_webhook_secret_encrypted=encrypted_new_webhook_secret,
            webhook_secret_hash=hash_webhook_secret(new_webhook_secret),
        )
        .on_conflict_do_nothing()
    )
    async with session.begin():
        await require_project_access(
            session,
            principal,
            project_id,
            permission=ProjectPermission.MANAGE,
            required_scopes=("projects:write",),
        )
        await session.execute(channel_insert)
        channel = await session.scalar(
            select(Channel)
            .where(
                Channel.project_id == project_id,
                Channel.channel_id == channel_id,
            )
            .with_for_update()
        )
        if channel is None:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="This MAX bot is already connected to another project",
            )
        if channel.max_bot_id not in (None, bot_id):
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="The channel is already assigned to another MAX bot",
            )

        channel.max_bot_id = bot_id
        channel.max_bot_access_token_encrypted = encrypted_access_token
        channel.max_webhook_registered_at = None
        webhook_secret = new_webhook_secret
        if (
            channel.max_webhook_secret_encrypted is not None
            and channel.webhook_secret_hash is not None
        ):
            try:
                stored_secret = decrypt_secret(
                    channel.max_webhook_secret_encrypted,
                    context=secret_context,
                )
            except SecretDecryptionError as exc:
                raise HTTPException(
                    status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                    detail=(
                        "Stored MAX credentials cannot be decrypted; "
                        "check SECRET_ENCRYPTION_KEY"
                    ),
                ) from exc
            if verify_webhook_secret(stored_secret, channel.webhook_secret_hash):
                webhook_secret = stored_secret
            else:
                channel.max_webhook_secret_encrypted = encrypted_new_webhook_secret
                channel.webhook_secret_hash = hash_webhook_secret(new_webhook_secret)
        else:
            channel.max_webhook_secret_encrypted = encrypted_new_webhook_secret
            channel.webhook_secret_hash = hash_webhook_secret(new_webhook_secret)

    await _register_max_webhook(
        max_api_client,
        access_token=access_token,
        webhook_url=webhook_url,
        webhook_secret=webhook_secret,
    )

    connect_response = MaxChannelConnectResponse(
        project_id=project_id,
        channel_id=channel_id,
        bot_id=bot_id,
        bot_name=bot_info.name or bot_info.first_name,
        bot_username=bot_info.username,
        webhook_url=webhook_url,
        connected=True,
    )

    async def finalize_connection() -> dict[str, Any]:
        channel = await session.scalar(
            select(Channel)
            .where(
                Channel.project_id == project_id,
                Channel.channel_id == channel_id,
            )
            .with_for_update()
        )
        if channel is None:
            raise LookupError(f"Channel {channel_id!r} does not exist")
        channel.max_webhook_registered_at = datetime.now(UTC)
        return connect_response.model_dump(mode="json")

    async with session.begin():
        response_data, _ = await execute_idempotently(
            session,
            scope=idempotency_scope,
            operation=idempotency_operation,
            key=idempotency_key,
            request_data=request_data,
            action=finalize_connection,
        )

    return MaxChannelConnectResponse.model_validate(response_data)
