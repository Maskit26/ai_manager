import asyncio
import json
from collections.abc import Callable
from typing import Any

import httpx
import pytest

from ai_seller_core.core.max_api import MAX_API_BASE_URL
from ai_seller_core.jobs.delivery import (
    DeliveryPermanentError,
    DeliveryRetryableError,
    DeliveryUnknownError,
)
from ai_seller_core.jobs.max_sender import MaxChannelSender
from ai_seller_core.jobs.production_handlers import build_production_handlers
from ai_seller_core.persistence.models import Channel


def test_max_sender_renders_common_actions_on_http_boundary(monkeypatch) -> None:
    _patch_decryption(monkeypatch)
    requests = []

    def handle(request):
        requests.append(request)
        return httpx.Response(200, json={"message": {"body": {"mid": "actions-mid"}}})

    payload = {
        "text": "Continue without contacts",
        "actions": [{"id": "skip_form", "label": "Continue", "payload": "a" * 32}],
    }

    async def verify():
        sender = _sender(handle)
        try:
            assert (
                await sender.send(
                    project_id="project-1",
                    channel_id="max:bot-1",
                    destination="max:dialog:201",
                    payload=payload,
                    idempotency_key="common-action",
                )
                == "actions-mid"
            )
        finally:
            await sender.client.aclose()

    asyncio.run(verify())
    assert len(requests) == 1
    body = json.loads(requests[0].content)
    assert "actions" not in body
    assert body["attachments"] == [
        {
            "type": "inline_keyboard",
            "payload": {
                "buttons": [[{"type": "callback", "text": "Continue", "payload": "a" * 32}]]
            },
        }
    ]
    assert payload["actions"][0]["id"] == "skip_form"


class _ChannelSession:
    def __init__(self, channel: Channel) -> None:
        self.channel = channel

    async def __aenter__(self) -> "_ChannelSession":
        return self

    async def __aexit__(self, *_: object) -> None:
        return None

    async def scalar(self, _statement: Any) -> Channel:
        return self.channel


class _ChannelSessionFactory:
    def __init__(self, channel: Channel) -> None:
        self.channel = channel

    def __call__(self) -> _ChannelSession:
        return _ChannelSession(self.channel)


def _channel() -> Channel:
    return Channel(
        project_id="project-1",
        channel_id="max:bot-1",
        provider="max",
        max_bot_access_token_encrypted="encrypted-token",
    )


def _sender(
    handler: Callable[[httpx.Request], httpx.Response],
) -> MaxChannelSender:
    client = httpx.AsyncClient(
        base_url=MAX_API_BASE_URL,
        transport=httpx.MockTransport(handler),
    )
    return MaxChannelSender(
        client=client,
        session_factory=_ChannelSessionFactory(_channel()),
    )


def _patch_decryption(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    contexts: list[str] = []

    def fake_decrypt_secret(value: str, *, context: str) -> str:
        assert value == "encrypted-token"
        contexts.append(context)
        return "test-bot-token"

    monkeypatch.setattr(
        "ai_seller_core.jobs.max_sender.decrypt_secret",
        fake_decrypt_secret,
    )
    return contexts


@pytest.mark.parametrize(
    ("destination", "query_parameter"),
    [
        ("max:dialog:201", "user_id"),
        ("max:chat:301", "chat_id"),
        ("max:channel:401", "chat_id"),
    ],
)
def test_max_sender_posts_message_and_returns_remote_id(
    monkeypatch: pytest.MonkeyPatch,
    destination: str,
    query_parameter: str,
) -> None:
    contexts = _patch_decryption(monkeypatch)
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return httpx.Response(200, json={"message": {"body": {"mid": "max-mid-1"}}})

    async def run() -> str:
        sender = _sender(handler)
        try:
            return await sender.send(
                project_id="project-1",
                channel_id="max:bot-1",
                destination=destination,
                payload={"text": "reply"},
                idempotency_key="outbox-key",
            )
        finally:
            await sender.client.aclose()

    assert asyncio.run(run()) == "max-mid-1"
    assert len(requests) == 1
    request = requests[0]
    assert request.method == "POST"
    assert request.url.path == "/messages"
    assert request.url.params[query_parameter] == destination.rsplit(":", 1)[1]
    assert request.headers["Authorization"] == "test-bot-token"
    assert request.read() == b'{"text":"reply"}'
    assert contexts == ["channel:project-1:max:bot-1:max-bot-access-token"]


@pytest.mark.parametrize(
    ("failure", "expected_error"),
    [
        (httpx.ConnectTimeout, DeliveryRetryableError),
        (httpx.ReadTimeout, DeliveryUnknownError),
    ],
)
def test_max_sender_distinguishes_safe_and_ambiguous_timeouts(
    monkeypatch: pytest.MonkeyPatch,
    failure: type[httpx.TimeoutException],
    expected_error: type[Exception],
) -> None:
    _patch_decryption(monkeypatch)

    def handler(request: httpx.Request) -> httpx.Response:
        raise failure("MAX request timed out", request=request)

    async def run() -> None:
        sender = _sender(handler)
        try:
            await sender.send(
                project_id="project-1",
                channel_id="max:bot-1",
                destination="max:dialog:201",
                payload={"text": "reply"},
                idempotency_key="outbox-key",
            )
        finally:
            await sender.client.aclose()

    with pytest.raises(expected_error):
        asyncio.run(run())


@pytest.mark.parametrize(
    ("status_code", "expected_error"),
    [
        (429, DeliveryRetryableError),
        (403, DeliveryPermanentError),
        (500, DeliveryUnknownError),
    ],
)
def test_max_sender_classifies_http_errors(
    monkeypatch: pytest.MonkeyPatch,
    status_code: int,
    expected_error: type[Exception],
) -> None:
    _patch_decryption(monkeypatch)

    def handler(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(status_code)

    async def run() -> None:
        sender = _sender(handler)
        try:
            await sender.send(
                project_id="project-1",
                channel_id="max:bot-1",
                destination="max:dialog:201",
                payload={"text": "reply"},
                idempotency_key="outbox-key",
            )
        finally:
            await sender.client.aclose()

    with pytest.raises(expected_error):
        asyncio.run(run())


def test_production_handlers_register_dialog_write_and_outbox_delivery() -> None:
    async def run() -> None:
        async with httpx.AsyncClient(base_url=MAX_API_BASE_URL) as client:
            handlers = build_production_handlers(
                worker_id="production-test-worker",
                lease_seconds=60,
                max_api_client=client,
                session_factory=_ChannelSessionFactory(_channel()),
            )
            assert callable(handlers["process_dialog_write"])
            assert callable(handlers["deliver_outbox_message"])

    asyncio.run(run())
