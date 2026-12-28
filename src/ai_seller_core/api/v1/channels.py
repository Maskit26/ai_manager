from __future__ import annotations

import hashlib
import secrets
from datetime import UTC, datetime
from hashlib import sha256
from typing import Any
from urllib.parse import quote
from uuid import UUID

import httpx
from fastapi import APIRouter, Header, HTTPException, Request, Response, status
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    SecretStr,
    ValidationError,
    field_validator,
    model_validator,
)
from sqlalchemy import select
from sqlalchemy.dialects.postgresql import insert as pg_insert

from ai_seller_core.api.auth import (
    BuyerContext,
    create_buyer_token,
)
from ai_seller_core.api.dependencies import (
    DatabaseSession,
    IdempotencyKey,
    MaxApiClient,
    ProjectManager,
    ProjectReader,
    require_customer_context_idempotency_key,
)
from ai_seller_core.api.v1.schemas import (
    COMMON_ERROR_RESPONSES,
    ContextRead,
    ContextRequest,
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
from ai_seller_core.persistence.customer_service import (
    authenticate_website_channel,
    issue_collection_context,
)
from ai_seller_core.persistence.idempotency_service import (
    execute_idempotently,
    get_idempotent_response,
)
from ai_seller_core.persistence.models import Channel, TenantSecret
from ai_seller_core.persistence.tenant_secret_service import (
    decode_tenant_secret_values,
    encode_secret_values,
    upsert_tenant_secret,
)


class ChannelListItem(BaseModel):
    project_id: str
    channel_id: str
    provider: str
    provider_channel_id: str | None
    connected: bool
    webhook_registered_at: datetime | None
    created_at: datetime
    updated_at: datetime

    model_config = ConfigDict(from_attributes=True, extra="forbid")


class ChannelListResponse(BaseModel):
    items: list[ChannelListItem]

    model_config = ConfigDict(extra="forbid")


router = APIRouter(tags=["channels"])


class MaxChannelConnectRequest(BaseModel):
    provider: str = Field(default="max", pattern=r"^[a-z0-9][a-z0-9_-]{0,31}$")
    credential_secret_id: str | None = Field(default=None, min_length=36, max_length=36)
    bot_access_token: SecretStr | None = None

    @field_validator("bot_access_token")
    @classmethod
    def validate_bot_access_token(cls, value: SecretStr | None) -> SecretStr | None:
        if value is not None and not value.get_secret_value().strip():
            raise ValueError("MAX bot access token must not be empty")
        return value

    @model_validator(mode="after")
    def validate_credentials(self) -> MaxChannelConnectRequest:
        if (self.bot_access_token is None) == (self.credential_secret_id is None):
            raise ValueError("Provide exactly one of bot_access_token or credential_secret_id")
        return self

    model_config = ConfigDict(extra="forbid")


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
    "/projects/{project_id}/channels/connect",
    response_model=MaxChannelConnectResponse,
    status_code=status.HTTP_200_OK,
    summary="Подключить поддерживаемого провайдера канала",
    description=(
        "Подключает поддерживаемый канал к проекту; сейчас реализован только MAX. "
        "Вход: `project_id` в пути, JSON с `provider` и одним из полей "
        "`bot_access_token` или `credential_secret_id`, Bearer JWT со scope "
        "`projects:write` и правом `MANAGE`, заголовок `Idempotency-Key`. "
        "При успехе возвращает HTTP 200 с `project_id`, `channel_id`, данными бота "
        "и `webhook_url`. Возвращает 422 для неподдерживаемого провайдера или "
        "невалидных credentials, 404 если секрет не найден, 409 если бот или "
        "канал уже подключён, 502 если MAX недоступен."
    ),
    responses=COMMON_ERROR_RESPONSES,
)
@router.post(
    "/projects/{project_id}/channels/max/connect",
    response_model=MaxChannelConnectResponse,
    status_code=status.HTTP_200_OK,
    summary="Подключить канал MAX к проекту",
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
    if body.provider != "max":
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail={
                "code": "unsupported_provider",
                "message": f"No channel connector is registered for {body.provider!r}.",
            },
        )

    idempotency_scope = f"account:{principal.account_id}"
    idempotency_operation = f"channels.{body.provider}.connect"
    request_data = {
        "project_id": project_id,
        "provider": body.provider,
    }
    if body.credential_secret_id is not None:
        request_data["credential_secret_id"] = body.credential_secret_id
    elif body.bot_access_token is not None:
        request_data["bot_access_token_sha256"] = hashlib.sha256(
            body.bot_access_token.get_secret_value().encode("utf-8")
        ).hexdigest()

    access_token: str | None = None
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
        if cached_response is None:
            if body.credential_secret_id is not None:
                credential_secret = await session.scalar(
                    select(TenantSecret).where(
                        TenantSecret.id == body.credential_secret_id,
                        TenantSecret.account_id == principal.account_id,
                        TenantSecret.provider == body.provider,
                    )
                )
                if credential_secret is None:
                    raise LookupError("Provider credentials were not found")
                try:
                    credentials = decode_tenant_secret_values(credential_secret)
                except (
                    SecretDecryptionError,
                    SecretEncryptionNotConfigured,
                    ValueError,
                ) as exc:
                    raise HTTPException(
                        status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
                        detail="Stored provider credentials cannot be decrypted.",
                    ) from exc
                access_token = credentials.get("bot_access_token") or credentials.get("value")
                if not access_token:
                    raise HTTPException(
                        status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                        detail={
                            "code": "invalid_provider_credentials",
                            "message": "MAX credentials must include bot_access_token.",
                        },
                    )
            elif body.bot_access_token is not None:
                access_token = body.bot_access_token.get_secret_value()
    if cached_response is not None:
        return MaxChannelConnectResponse.model_validate(cached_response)
    if access_token is None:
        raise RuntimeError("MAX credentials were not resolved")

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
            provider=body.provider,
            credential_secret_id=body.credential_secret_id,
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
        channel.provider = body.provider
        channel.max_bot_access_token_encrypted = encrypted_access_token
        if body.credential_secret_id is not None:
            channel.credential_secret_id = body.credential_secret_id
        else:
            credential_secret = await upsert_tenant_secret(
                session,
                account_id=principal.account_id,
                provider=body.provider,
                name=f"channel:{project_id}:{channel_id}:credentials",
                value=encode_secret_values({"bot_access_token": access_token}),
                value_format="json",
            )
            channel.credential_secret_id = credential_secret.id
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
                        "Stored MAX credentials cannot be decrypted; check SECRET_ENCRYPTION_KEY"
                    ),
                ) from exc
            if verify_webhook_secret(stored_secret, channel.webhook_secret_hash):
                webhook_secret = stored_secret
            else:
                channel.max_webhook_secret_encrypted = encrypted_new_webhook_secret
                channel.webhook_secret_hash = hash_webhook_secret(new_webhook_secret)
            webhook_secret_record = await upsert_tenant_secret(
                session,
                account_id=principal.account_id,
                provider=body.provider,
                name=f"channel:{project_id}:{channel_id}:webhook-secret",
                value=webhook_secret,
            )
            channel.webhook_secret_id = webhook_secret_record.id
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


@router.get(
    "/projects/{project_id}/channels",
    response_model=ChannelListResponse,
    summary="Получить список каналов проекта",
    description=(
        "Возвращает каналы проекта без секретных данных провайдера. Вход: "
        "`project_id` в пути и Bearer JWT со scope `projects:read` и правом "
        "чтения проекта; параметры запроса и тело не требуются. Ответ HTTP 200 "
        "содержит `items` с `project_id`, `channel_id`, `provider`, "
        "`provider_channel_id`, `connected`, `webhook_registered_at`, "
        "`created_at` и `updated_at`."
    ),
    responses=COMMON_ERROR_RESPONSES,
)
async def list_project_channels(
    project_id: str,
    session: DatabaseSession,
    principal: ProjectReader,
) -> ChannelListResponse:
    async with session.begin():
        await require_project_access(
            session,
            principal,
            project_id,
            permission=ProjectPermission.READ,
            required_scopes=("projects:read",),
        )
        channels = (
            await session.scalars(
                select(Channel)
                .where(Channel.project_id == project_id)
                .order_by(Channel.provider, Channel.channel_id)
            )
        ).all()
        return ChannelListResponse(
            items=[
                ChannelListItem(
                    project_id=channel.project_id,
                    channel_id=channel.channel_id,
                    provider=channel.provider,
                    provider_channel_id=channel.max_bot_id,
                    connected=channel.max_webhook_registered_at is not None,
                    webhook_registered_at=channel.max_webhook_registered_at,
                    created_at=channel.created_at,
                    updated_at=channel.updated_at,
                )
                for channel in channels
            ]
        )


@router.post(
    "/projects/{project_id}/channels/{channel_id}/customer-contexts",
    status_code=201,
    response_model=ContextRead,
)
async def create_customer_context(
    project_id: UUID,
    channel_id: str,
    body: ContextRequest,
    response: Response,
    session: DatabaseSession,
    secret: str | None = Header(default=None, alias="X-Chat-Channel-Secret"),
    key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, object]:
    async with session.begin():
        project, channel = await authenticate_website_channel(
            session,
            project_id=str(project_id),
            channel_id=channel_id,
            secret=secret,
        )
        idempotency_key = require_customer_context_idempotency_key(key)
        binding = f"{project.account_id}:{project.id}:{channel.channel_id}"
        result, _ = await execute_idempotently(
            session,
            scope=f"website-adapter:{sha256(binding.encode('utf-8')).hexdigest()}",
            operation="customer.context.issue",
            key=idempotency_key,
            request_data=body.model_dump(),
            action=lambda: issue_collection_context(
                session,
                project=project,
                channel=channel,
                external_user_id=body.external_user_id,
                external_chat_id=body.external_chat_id,
            ),
        )
        context = BuyerContext.model_validate(result["context"])
        expires_at = datetime.fromisoformat(result["expires_at"])
        token = create_buyer_token(context, expires_at=expires_at)
    response.headers["Cache-Control"] = "no-store"
    return {
        "context_token": token,
        "expires_at": result["expires_at"],
        "collection_id": context.collection_id,
    }
