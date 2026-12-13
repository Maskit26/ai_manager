from copy import deepcopy
from datetime import UTC, datetime

import pytest
from pydantic import ValidationError

from ai_seller_core.dialog.settings import (
    DEFAULT_DIALOG_SETTINGS,
    DialogSettingsV1,
    is_within_schedule,
    outbound_delay_seconds,
    split_outbound_texts,
)


def test_default_dialog_settings_are_valid() -> None:
    settings = DialogSettingsV1.model_validate(DEFAULT_DIALOG_SETTINGS)

    assert settings.history.max_messages == 20
    assert settings.inbound_buffer.quiet_period_seconds == 10
    assert settings.outbound_splitting.fixed_delay_seconds == 4
    assert settings.operator.handoff.after_missed_action == "resume_on_unmatched"
    assert settings.schedule.days_of_week == [
        "monday",
        "tuesday",
        "wednesday",
        "thursday",
        "friday",
    ]


def test_dialog_settings_reject_agent_prompt_field() -> None:
    invalid_settings = deepcopy(DEFAULT_DIALOG_SETTINGS)
    invalid_settings["prompt"] = "Agent prompt belongs to the Agent config"

    with pytest.raises(ValidationError):
        DialogSettingsV1.model_validate(invalid_settings)


def test_dialog_settings_reject_invalid_conditional_fields() -> None:
    invalid_settings = deepcopy(DEFAULT_DIALOG_SETTINGS)
    invalid_settings["outbound_splitting"]["split_mode"] = "custom_separator"

    with pytest.raises(ValidationError):
        DialogSettingsV1.model_validate(invalid_settings)


def test_dialog_settings_reject_schedule_without_intervals() -> None:
    invalid_settings = deepcopy(DEFAULT_DIALOG_SETTINGS)
    invalid_settings["schedule"]["work_intervals"] = []

    with pytest.raises(ValidationError):
        DialogSettingsV1.model_validate(invalid_settings)


def test_schedule_uses_project_timezone_when_not_overridden() -> None:
    settings = DialogSettingsV1.model_validate(DEFAULT_DIALOG_SETTINGS)

    assert is_within_schedule(
        settings.schedule,
        now=datetime(2026, 12, 14, 8, 0, tzinfo=UTC),
        project_timezone="Europe/Moscow",
    )
    assert not is_within_schedule(
        settings.schedule,
        now=datetime(2026, 12, 14, 17, 0, tzinfo=UTC),
        project_timezone="Europe/Moscow",
    )


def test_outbound_splitting_and_delay_are_deterministic() -> None:
    settings = DialogSettingsV1.model_validate(DEFAULT_DIALOG_SETTINGS)

    assert split_outbound_texts(("Первое\nВторое\n\nТретье",), settings.outbound_splitting) == (
        "Первое",
        "Второе",
        "Третье",
    )
    assert outbound_delay_seconds(
        settings.outbound_splitting,
        text="Первое",
        seed="event-1:0",
    ) == 4
