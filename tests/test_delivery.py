import asyncio

import pytest

from ai_seller_core.jobs.delivery import (
    ChannelSenderRegistry,
    DeliveryPermanentError,
    _max_delivery_destination,
)


@pytest.mark.parametrize("destination", ["max:dialog:opaque", "max:chat:opaque"])
def test_other_adapter_destination_is_not_interpreted_as_max(destination):
    assert (
        _max_delivery_destination(destination, "plain:opaque-user", channel_provider="plain")
        == destination
    )


@pytest.mark.parametrize("supports_actions", [False, True])
def test_registry_respects_adapter_actions_capability(supports_actions):
    class Sender:
        async def send(self, **kwargs):
            self.received = kwargs
            return "sent"

    sender = Sender()
    if supports_actions:
        sender.supports_actions = True
    payload = {
        "text": "To continue without contacts, send Skip form",
        "actions": [{"id": "skip_form", "label": "Continue", "payload": "nonce"}],
    }
    registry = ChannelSenderRegistry({"plain": sender})
    result = asyncio.run(
        registry.send(
            project_id="project",
            channel_id="plain:channel",
            destination="opaque-room",
            payload=payload,
            idempotency_key="once",
        )
    )
    assert result == "sent"
    assert sender.received["destination"] == "opaque-room"
    assert sender.received["payload"]["text"] == payload["text"]
    assert ("actions" in sender.received["payload"]) is supports_actions
    assert payload["actions"][0]["id"] == "skip_form"


@pytest.mark.parametrize(
    ("external_chat_id", "customer_id", "expected"),
    [
        ("max:dialog:201", "max:101", "max:dialog:101"),
        ("max:dialog:201", "max:201", "max:dialog:201"),
        ("max:chat:301", "max:101", "max:chat:301"),
        ("max:channel:401", "max:101", "max:channel:401"),
        ("other:dialog:201", "max:101", "other:dialog:201"),
    ],
)
def test_max_delivery_destination_uses_user_id_for_personal_dialog(
    external_chat_id: str,
    customer_id: str,
    expected: str,
) -> None:
    assert _max_delivery_destination(external_chat_id, customer_id) == expected


def test_max_delivery_destination_rejects_personal_dialog_without_max_user_id() -> None:
    with pytest.raises(DeliveryPermanentError, match="customer user ID"):
        _max_delivery_destination("max:dialog:201", "other:101")
