import asyncio
import json
from copy import deepcopy
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
from alembic import command
from alembic.config import Config
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError
from sqlalchemy import func, insert, select, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.api.auth import get_current_principal
from ai_seller_core.api.dependencies import get_max_api_client
from ai_seller_core.api.error_handlers import register_exception_handlers
from ai_seller_core.api.v1.router import router as v1_router
from ai_seller_core.api.v1.webhooks import (
    MaxWebhookUpdate,
    _normalize_update,
    _provider_event_id,
)
from ai_seller_core.core.config import Settings, get_settings
from ai_seller_core.core.secret_store import (
    SecretDecryptionError,
    decrypt_secret,
    encrypt_secret,
)
from ai_seller_core.core.webhook_secrets import (
    hash_webhook_secret,
    verify_webhook_secret,
)
from ai_seller_core.dialog.settings import DEFAULT_DIALOG_SETTINGS
from ai_seller_core.persistence.access_policy import AccountRole, Principal
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.models import (
    Account,
    BackgroundJob,
    Channel,
    InboxEvent,
    Project,
    ProjectDialogSettings,
)

ROOT = Path(__file__).resolve().parents[1]


def _upgrade_head(sync_connection) -> None:
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "migrations"))
    config.attributes["connection"] = sync_connection
    command.upgrade(config, "head")


def test_webhook_secret_hash_is_one_way_and_verifiable() -> None:
    secret = "tenant-max-webhook-test-secret"
    secret_hash = hash_webhook_secret(secret)

    assert secret_hash != secret
    assert verify_webhook_secret(secret, secret_hash)
    assert not verify_webhook_secret("another-tenant-secret", secret_hash)


def test_encrypted_secret_is_scoped_to_its_context(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv(
        "SECRET_ENCRYPTION_KEY",
        "test-max-secret-encryption-key-0123456789-abcdefgh",
    )
    get_settings.cache_clear()
    try:
        encrypted = encrypt_secret(
            "max-bot-token",
            context="channel:project:max:123:max-bot-access-token",
        )

        assert encrypted != "max-bot-token"
        assert (
            decrypt_secret(
                encrypted,
                context="channel:project:max:123:max-bot-access-token",
            )
            == "max-bot-token"
        )
        with pytest.raises(SecretDecryptionError):
            decrypt_secret(
                encrypted,
                context="channel:other-project:max:123:max-bot-access-token",
            )
    finally:
        get_settings.cache_clear()


def test_max_message_created_normalization() -> None:
    update = MaxWebhookUpdate.model_validate(
        {
            "update_type": "message_created",
            "timestamp": 1730000000000,
            "message": {
                "sender": {"user_id": 101},
                "recipient": {"chat_type": "dialog", "chat_id": 201},
                "body": {"mid": "mid-message", "text": "Hello"},
            },
        }
    )

    event_type, normalized_event, ignored = _normalize_update(update)

    assert event_type == "message"
    assert ignored is False
    assert normalized_event["customer_id"] == "max:101"
    assert normalized_event["external_chat_id"] == "max:dialog:201"
    assert normalized_event["external_message_id"] == "mid-message"
    assert normalized_event["text"] == "Hello"


@pytest.mark.parametrize("link_type", ["reply", "forward"])
def test_max_confirmation_message_preserves_answer_origin(link_type: str) -> None:
    update = MaxWebhookUpdate.model_validate(
        {
            "update_type": "message_created",
            "timestamp": 1730000000000,
            "message": {
                "sender": {"user_id": 101},
                "recipient": {"chat_type": "dialog", "chat_id": 201},
                "body": {"mid": "buyer-answer", "text": "Да"},
                "link": {"type": link_type, "message": {"mid": "original-question"}},
            },
        }
    )

    event_type, normalized, ignored = _normalize_update(update)

    assert event_type == "message" and not ignored
    assert normalized["customer_id"] == "max:101"
    assert normalized["external_message_id"] == "buyer-answer"
    if link_type == "reply":
        assert normalized["reply_to_message_id"] == "original-question"
        assert not normalized.get("is_forwarded")
    else:
        assert normalized["is_forwarded"] is True
        assert "reply_to_message_id" not in normalized


def test_max_confirmation_callback_preserves_question_message() -> None:
    update = MaxWebhookUpdate.model_validate(
        {
            "update_type": "message_callback",
            "timestamp": 1730000000000,
            "callback": {
                "callback_id": "buyer-click",
                "timestamp": 1730000000000,
                "user": {"user_id": 101},
                "payload": "lc:" + "a" * 32,
            },
            "message": {
                "recipient": {"chat_type": "dialog", "chat_id": 201},
                "body": {"mid": "original-question"},
            },
        }
    )

    event_type, normalized, ignored = _normalize_update(update)

    assert event_type == "callback" and not ignored
    assert normalized["customer_id"] == "max:101"
    assert normalized["external_message_id"] == "buyer-click"
    assert normalized["reply_to_message_id"] == "original-question"



def test_max_provider_event_id_is_stable_across_json_key_order() -> None:
    first = MaxWebhookUpdate.model_validate(
        {
            "update_type": "message_created",
            "timestamp": 1730000000000,
            "message": {
                "sender": {"user_id": 101},
                "recipient": {"chat_type": "dialog", "chat_id": 201},
                "body": {"mid": "mid-message", "text": "Hello"},
            },
        }
    )
    replay = MaxWebhookUpdate.model_validate(
        {
            "message": {
                "body": {"text": "Hello", "mid": "mid-message"},
                "recipient": {"chat_id": 201, "chat_type": "dialog"},
                "sender": {"user_id": 101},
            },
            "timestamp": 1730000000000,
            "update_type": "message_created",
        }
    )

    assert _provider_event_id(first) == _provider_event_id(replay)


def test_max_webhook_authentication_and_deduplication(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("PUBLIC_API_BASE_URL", "https://api.example.test")
    monkeypatch.setenv(
        "SECRET_ENCRYPTION_KEY",
        "test-max-secret-encryption-key-0123456789-abcdefgh",
    )
    get_settings.cache_clear()
    try:
        database_url = Settings().database_url.get_secret_value()
    except ValidationError:
        get_settings.cache_clear()
        pytest.skip("Configure DATABASE_URL for PostgreSQL MAX webhook tests")

    async def run() -> None:
        admin_engine = create_async_engine(database_url)
        schema = f"test_max_webhook_{uuid4().hex}"
        async with admin_engine.begin() as connection:
            await connection.execute(text(f'CREATE SCHEMA "{schema}"'))

        engine = create_async_engine(
            database_url,
            connect_args={"server_settings": {"search_path": schema}},
        )
        try:
            async with engine.begin() as connection:
                await connection.run_sync(_upgrade_head)

            session_factory = async_sessionmaker(engine, expire_on_commit=False)
            account_a_id = str(uuid4())
            account_b_id = str(uuid4())
            project_a_id = str(uuid4())
            project_b_id = str(uuid4())
            async with session_factory() as session, session.begin():
                await session.execute(
                    insert(Account).values(id=account_a_id, status="active")
                )
                await session.execute(
                    insert(Account).values(id=account_b_id, status="active")
                )
                for account_id, project_id in (
                    (account_a_id, project_a_id),
                    (account_b_id, project_b_id),
                ):
                    await session.execute(
                        insert(Project).values(
                            id=project_id,
                            account_id=account_id,
                            locale="en",
                            timezone="UTC",
                            settings={},
                            status="active",
                        )
                    )
                    session.add(
                        ProjectDialogSettings(
                            project_id=project_id,
                            revision=1,
                            settings=deepcopy(DEFAULT_DIALOG_SETTINGS),
                        )
                    )

            current_principal = [
                Principal(
                    user_id=str(uuid4()),
                    account_id=account_a_id,
                    role=AccountRole.ADMIN,
                    scopes=frozenset({"projects:write"}),
                )
            ]
            app = FastAPI()
            register_exception_handlers(app)
            app.state.settings = Settings()
            app.include_router(v1_router)

            async def override_session():
                async with session_factory() as session:
                    yield session

            app.dependency_overrides[get_session] = override_session
            app.dependency_overrides[get_current_principal] = (
                lambda: current_principal[0]
            )
            token_a = "test-max-bot-access-token-a"
            token_b = "test-max-bot-access-token-b"
            profiles = {
                token_a: {
                    "user_id": 99001,
                    "is_bot": True,
                    "name": "Test bot A",
                    "username": "test_bot_a",
                },
                token_b: {
                    "user_id": 99002,
                    "is_bot": True,
                    "name": "Test bot B",
                    "username": "test_bot_b",
                },
            }
            subscriptions: dict[str, dict[str, object]] = {}
            subscription_calls: list[tuple[str, dict[str, object]]] = []
            fail_next_subscription: set[str] = {token_a}

            def max_api_handler(request: httpx.Request) -> httpx.Response:
                token = request.headers.get("Authorization", "")
                if request.url.path == "/me":
                    profile = profiles.get(token)
                    if profile is None:
                        return httpx.Response(401)
                    return httpx.Response(200, json=profile)
                if request.url.path == "/subscriptions":
                    if token not in profiles:
                        return httpx.Response(401)
                    subscription_data = json.loads(request.content)
                    subscriptions[token] = subscription_data
                    subscription_calls.append((token, subscription_data))
                    if token in fail_next_subscription:
                        fail_next_subscription.remove(token)
                        return httpx.Response(500)
                    return httpx.Response(200, json={"success": True})
                return httpx.Response(404)

            message_update = {
                "update_type": "message_created",
                "timestamp": 1730000000000,
                "message": {
                    "sender": {"user_id": 101},
                    "recipient": {
                        "chat_type": "dialog",
                        "chat_id": 201,
                        "user_id": 999,
                    },
                    "body": {"mid": "mid-message-a", "text": "Hello"},
                },
            }
            callback_update = {
                "update_type": "message_callback",
                "timestamp": 1730000001000,
                "callback": {
                    "callback_id": "keyboard-a",
                    "timestamp": 1730000001000,
                    "payload": "choose_option",
                    "user": {"user_id": 101},
                },
                "message": {
                    "recipient": {
                        "chat_type": "dialog",
                        "chat_id": 201,
                        "user_id": 999,
                    },
                    "body": {"mid": "mid-original"},
                },
            }

            async with httpx.AsyncClient(
                base_url="https://platform-api2.max.ru",
                transport=httpx.MockTransport(max_api_handler),
            ) as max_api_client:
                app.dependency_overrides[get_max_api_client] = lambda: max_api_client
                async with AsyncClient(
                    transport=ASGITransport(app=app),
                    base_url="http://test",
                ) as client:
                    connect_a_path = (
                        f"/api/v1/projects/{project_a_id}/channels/connect"
                    )
                    saved_credentials = await client.put(
                        f"/api/v1/projects/{project_a_id}/secrets",
                        json={
                            "provider": "max",
                            "name": "max-primary",
                            "values": {"bot_access_token": token_a},
                        },
                    )
                    assert saved_credentials.status_code == 200
                    credential_secret_id = saved_credentials.json()["id"]
                    secret_metadata = await client.get(
                        f"/api/v1/projects/{project_a_id}/secrets"
                    )
                    assert secret_metadata.status_code == 200
                    metadata_items = secret_metadata.json()["items"]
                    assert len(metadata_items) == 1
                    assert {
                        key: metadata_items[0][key]
                        for key in ("id", "provider", "name")
                    } == {
                        "id": credential_secret_id,
                        "provider": "max",
                        "name": "max-primary",
                    }
                    assert "values" not in metadata_items[0]

                    failed_connect = await client.post(
                        connect_a_path,
                        headers={"Idempotency-Key": "connect-a-first"},
                        json={
                            "provider": "max",
                            "credential_secret_id": credential_secret_id,
                        },
                    )
                    assert failed_connect.status_code == 502
                    failed_secret = subscriptions[token_a]["secret"]
                    async with session_factory() as session:
                        pending_channel = await session.scalar(
                            select(Channel).where(
                                Channel.project_id == project_a_id,
                                Channel.channel_id == "max:99001",
                            )
                        )
                    assert pending_channel is not None
                    assert pending_channel.max_webhook_registered_at is None

                    response = await client.post(
                        connect_a_path,
                        headers={"Idempotency-Key": "connect-a-first"},
                        json={
                            "provider": "max",
                            "credential_secret_id": credential_secret_id,
                        },
                    )
                    assert response.status_code == 200
                    channel_a_id = response.json()["channel_id"]
                    secret_a = subscriptions[token_a]["secret"]
                    assert secret_a == failed_secret
                    assert isinstance(secret_a, str)
                    assert subscriptions[token_a]["update_types"] == [
                        "message_created",
                        "message_callback",
                    ]
                    assert subscriptions[token_a]["url"].endswith(
                        f"/api/v1/webhooks/max/{project_a_id}/max%3A99001"
                    )

                    reconnect = await client.post(
                        connect_a_path,
                        headers={"Idempotency-Key": "connect-a-retry"},
                        json={
                            "provider": "max",
                            "credential_secret_id": credential_secret_id,
                        },
                    )
                    assert reconnect.status_code == 200
                    assert subscriptions[token_a]["secret"] == secret_a

                    calls_before_replay = len(subscription_calls)
                    replayed_connect = await client.post(
                        connect_a_path,
                        headers={"Idempotency-Key": "connect-a-first"},
                        json={
                            "provider": "max",
                            "credential_secret_id": credential_secret_id,
                        },
                    )
                    assert replayed_connect.status_code == 200
                    assert len(subscription_calls) == calls_before_replay

                    conflicting_connect = await client.post(
                        connect_a_path,
                        headers={"Idempotency-Key": "connect-a-first"},
                        json={"bot_access_token": token_b},
                    )
                    assert conflicting_connect.status_code == 409
                    assert token_b not in subscriptions

                    async with session_factory() as session:
                        stored_channel = await session.scalar(
                            select(Channel).where(
                                Channel.project_id == project_a_id,
                                Channel.channel_id == channel_a_id,
                            )
                        )
                    assert stored_channel is not None
                    assert stored_channel.max_bot_id == "99001"
                    assert stored_channel.credential_secret_id == credential_secret_id
                    assert stored_channel.webhook_secret_id is not None
                    assert stored_channel.max_webhook_registered_at is not None
                    assert stored_channel.max_bot_access_token_encrypted != token_a
                    assert decrypt_secret(
                        stored_channel.max_bot_access_token_encrypted,
                        context=(
                            f"channel:{project_a_id}:{channel_a_id}:"
                            "max-bot-access-token"
                        ),
                    ) == token_a
                    assert stored_channel.max_webhook_secret_encrypted != secret_a
                    assert verify_webhook_secret(
                        secret_a,
                        stored_channel.webhook_secret_hash,
                    )

                    current_principal[0] = Principal(
                        user_id=str(uuid4()),
                        account_id=account_b_id,
                        role=AccountRole.ADMIN,
                        scopes=frozenset({"projects:write"}),
                    )
                    connect_b_path = (
                        f"/api/v1/projects/{project_b_id}/channels/max/connect"
                    )
                    response = await client.post(
                        connect_b_path,
                        headers={"Idempotency-Key": "connect-b-first"},
                        json={"bot_access_token": token_b},
                    )
                    assert response.status_code == 200
                    channel_b_id = response.json()["channel_id"]
                    secret_b = subscriptions[token_b]["secret"]
                    assert isinstance(secret_b, str)

                    webhook_a = (
                        f"/api/v1/webhooks/max/{project_a_id}/{channel_a_id}"
                    )
                    webhook_b = (
                        f"/api/v1/webhooks/max/{project_b_id}/{channel_b_id}"
                    )
                    response = await client.post(
                        webhook_a,
                        headers={"X-Max-Bot-Api-Secret": secret_a},
                        json=message_update,
                    )
                    assert response.status_code == 200
                    message_result = response.json()
                    assert message_result["ok"] is True
                    assert message_result["duplicate"] is False
                    assert message_result["ignored"] is False

                    replay = await client.post(
                        webhook_a,
                        headers={"X-Max-Bot-Api-Secret": secret_a},
                        json=message_update,
                    )
                    assert replay.status_code == 200
                    assert replay.json()["event_id"] == message_result["event_id"]
                    assert replay.json()["duplicate"] is True

                    invalid_tenant_secret = await client.post(
                        webhook_b,
                        headers={"X-Max-Bot-Api-Secret": secret_a},
                        json=message_update,
                    )
                    assert invalid_tenant_secret.status_code == 401
                    unknown_channel = await client.post(
                        f"/api/v1/webhooks/max/{project_b_id}/not-a-channel",
                        headers={"X-Max-Bot-Api-Secret": secret_a},
                        json=message_update,
                    )
                    assert unknown_channel.status_code == 401

                    response = await client.post(
                        webhook_b,
                        headers={"X-Max-Bot-Api-Secret": secret_b},
                        json=message_update,
                    )
                    assert response.status_code == 200
                    assert response.json()["duplicate"] is False

                    response = await client.post(
                        webhook_a,
                        headers={"X-Max-Bot-Api-Secret": secret_a},
                        json=callback_update,
                    )
                    assert response.status_code == 200
                    callback_result = response.json()
                    assert callback_result["duplicate"] is False
                    assert callback_result["ignored"] is False

                    replay = await client.post(
                        webhook_a,
                        headers={"X-Max-Bot-Api-Secret": secret_a},
                        json=callback_update,
                    )
                    assert replay.status_code == 200
                    assert replay.json()["duplicate"] is True

            async with session_factory() as session:
                inbox_events = (
                    await session.scalars(
                        select(InboxEvent).where(
                            InboxEvent.project_id.in_(
                                (project_a_id, project_b_id)
                            )
                        )
                    )
                ).all()
                job_count = await session.scalar(
                    select(func.count())
                    .select_from(BackgroundJob)
                    .where(
                        BackgroundJob.project_id.in_(
                            (project_a_id, project_b_id)
                        ),
                        BackgroundJob.queue == "inbound_dialog",
                    )
                )

            assert len(inbox_events) == 3
            assert job_count == 3
            message_event = next(
                event
                for event in inbox_events
                if event.project_id == project_a_id
                and event.event_type == "message"
            )
            assert message_event.normalized_event["customer_id"] == "max:101"
            assert (
                message_event.normalized_event["external_chat_id"]
                == "max:dialog:201"
            )
            assert message_event.normalized_event["text"] == "Hello"
            callback_event = next(
                event
                for event in inbox_events
                if event.project_id == project_a_id
                and event.event_type == "callback"
            )
            assert callback_event.normalized_event["text"] == "choose_option"
        finally:
            await engine.dispose()
            async with admin_engine.begin() as connection:
                await connection.execute(
                    text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
                )
            await admin_engine.dispose()

    try:
        asyncio.run(run())
    finally:
        get_settings.cache_clear()
