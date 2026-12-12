from copy import deepcopy

import pytest
from pydantic import ValidationError

from ai_seller_core.dialog.settings import DEFAULT_DIALOG_SETTINGS, DialogSettingsV1
from ai_seller_core.jobs.inbox_handler import _resolve_media_reply


def test_media_fallback_uses_configured_reply() -> None:
    settings = DialogSettingsV1.model_validate(DEFAULT_DIALOG_SETTINGS)

    fallback, error = _resolve_media_reply(settings, [{"kind": "image"}])

    assert fallback == "Пожалуйста, опишите изображение текстом."
    assert error is None


@pytest.mark.parametrize(
    ("section", "field", "value"),
    [
        ("audio", "mode", "transcribe"),
        ("image", "mode", "recognize"),
        ("video", "mode", "recognize"),
        ("files", "pdf_processing", True),
        ("voice_reply", "enabled", True),
    ],
)
def test_unsupported_media_processing_is_rejected_at_settings_validation(
    section: str,
    field: str,
    value: object,
) -> None:
    settings_data = deepcopy(DEFAULT_DIALOG_SETTINGS)
    settings_data["media"][section][field] = value
    if section == "voice_reply" and value is True:
        settings_data["media"]["voice_reply"]["voice_id"] = "voice-1"

    with pytest.raises(ValidationError):
        DialogSettingsV1.model_validate(settings_data)
