import pytest
from fastapi import HTTPException

from ai_seller_core.api.v1.webhooks import MaxWebhookUpdate, _normalize_update


def test_max_media_only_message_is_normalized() -> None:
    update = MaxWebhookUpdate.model_validate(
        {
            "update_type": "message_created",
            "timestamp": 1730000000000,
            "message": {
                "sender": {"user_id": 101},
                "recipient": {"chat_type": "dialog", "chat_id": 201},
                "body": {
                    "mid": "mid-audio",
                    "attachments": [
                        {
                            "type": "audio",
                            "payload": {"token": "audio-token"},
                            "transcription": "recognized words",
                        }
                    ],
                },
            },
        }
    )

    event_type, normalized_event, ignored = _normalize_update(update)

    assert event_type == "message"
    assert ignored is False
    assert normalized_event["text"] == ""
    assert normalized_event["media"] == [
        {
            "kind": "audio",
            "provider_type": "audio",
        }
    ]


def test_max_media_attachments_must_be_an_array() -> None:
    update = MaxWebhookUpdate.model_validate(
        {
            "update_type": "message_created",
            "timestamp": 1730000000000,
            "message": {
                "sender": {"user_id": 101},
                "recipient": {"chat_type": "dialog", "chat_id": 201},
                "body": {
                    "mid": "mid-invalid",
                    "attachments": "not-an-array",
                },
            },
        }
    )

    with pytest.raises(HTTPException) as error:
        _normalize_update(update)

    assert error.value.status_code == 422
