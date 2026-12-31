from __future__ import annotations

import re
import unicodedata
from datetime import datetime, time, timedelta
from hashlib import sha256
from math import ceil
from typing import Literal
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import phonenumbers
from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class _StrictSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class HistorySettings(_StrictSettings):
    max_messages: int = Field(ge=1, le=1000)
    max_tokens: int | None = Field(ge=1, le=1_000_000)
    max_age_seconds: int | None = Field(ge=60, le=31_536_000)


class HandoffSettings(_StrictSettings):
    accept_timeout_seconds: int = Field(ge=1, le=3600)
    search_window_minutes: int = Field(ge=1, le=1440)
    after_missed_action: Literal["pause", "resume_on_unmatched"]


class OperatorSettings(_StrictSettings):
    pause_on_operator_message: bool
    ignore_first_operator_message: bool
    auto_resume_after_seconds: int | None = Field(ge=1, le=604_800)
    exclude_phrases: list[str] = Field(max_length=100)
    stop_phrases: list[str] = Field(max_length=100)
    resume_phrases: list[str] = Field(max_length=100)
    handoff: HandoffSettings

    @model_validator(mode="after")
    def normalize_phrases(self) -> OperatorSettings:
        for field_name in ("exclude_phrases", "stop_phrases", "resume_phrases"):
            phrases = [phrase.strip() for phrase in getattr(self, field_name)]
            if any(not phrase or len(phrase) > 200 for phrase in phrases):
                raise ValueError(f"{field_name} items must contain 1 to 200 characters")
            setattr(self, field_name, phrases)
        return self


class InboundBufferSettings(_StrictSettings):
    enabled: bool
    quiet_period_seconds: int = Field(ge=1, le=300)


class OutboundSplittingSettings(_StrictSettings):
    enabled: bool
    split_mode: Literal[
        "double_newline",
        "single_newline",
        "sentence_count",
        "custom_separator",
    ]
    sentences_per_message: int = Field(ge=1, le=30)
    custom_separator: str | None = Field(default=None, min_length=1, max_length=100)
    delay_mode: Literal["none", "fixed", "random", "text_length"]
    fixed_delay_seconds: int = Field(ge=0, le=30)
    random_delay_min_seconds: int = Field(ge=1, le=30)
    random_delay_max_seconds: int = Field(ge=1, le=30)
    seconds_per_100_characters: int = Field(ge=0, le=30)
    max_delay_seconds: int = Field(ge=0, le=30)
    interrupt_on_customer_message: bool

    @model_validator(mode="after")
    def validate_split_settings(self) -> OutboundSplittingSettings:
        if self.split_mode == "custom_separator" and self.custom_separator is None:
            raise ValueError("custom_separator is required for custom_separator split_mode")
        if self.split_mode != "custom_separator" and self.custom_separator is not None:
            raise ValueError("custom_separator must be null unless split_mode is custom_separator")
        if self.random_delay_max_seconds < self.random_delay_min_seconds:
            raise ValueError("random_delay_max_seconds must be >= random_delay_min_seconds")
        return self


class WorkInterval(_StrictSettings):
    start: str
    end: str

    @model_validator(mode="after")
    def validate_interval(self) -> WorkInterval:
        if not _is_clock_time(self.start) or not _is_clock_time(self.end):
            raise ValueError("work interval times must use HH:MM")
        if time.fromisoformat(self.start) >= time.fromisoformat(self.end):
            raise ValueError("work interval start must be before end")
        return self


class ScheduleSettings(_StrictSettings):
    enabled: bool
    timezone: str | None
    days_of_week: list[
        Literal["monday", "tuesday", "wednesday", "thursday", "friday", "saturday", "sunday"]
    ]
    work_intervals: list[WorkInterval]

    @model_validator(mode="after")
    def validate_schedule(self) -> ScheduleSettings:
        if len(set(self.days_of_week)) != len(self.days_of_week):
            raise ValueError("days_of_week must not contain duplicates")
        if self.enabled and (not self.days_of_week or not self.work_intervals):
            raise ValueError("enabled schedule requires at least one day and work interval")
        if self.timezone is not None:
            try:
                ZoneInfo(self.timezone)
            except ZoneInfoNotFoundError as exc:
                raise ValueError("timezone must be a valid IANA timezone") from exc
        intervals = sorted(
            (time.fromisoformat(item.start), time.fromisoformat(item.end))
            for item in self.work_intervals
        )
        if any(
            current_start < previous_end
            for (_, previous_end), (current_start, _) in zip(
                intervals,
                intervals[1:],
                strict=False,
            )
        ):
            raise ValueError("work_intervals must not overlap")
        return self


class AudioSettings(_StrictSettings):
    mode: Literal["ignore", "fallback_reply"]
    transcription_model_id: str | None
    transcribe_operator_audio: bool
    fallback_text: str | None

    @model_validator(mode="after")
    def validate_audio(self) -> AudioSettings:
        if self.transcription_model_id is not None or self.transcribe_operator_audio:
            raise ValueError("Audio transcription is not supported by this runtime")
        _validate_fallback(self.mode, self.fallback_text)
        return self


class VoiceReplySettings(_StrictSettings):
    enabled: bool
    voice_id: str | None

    @model_validator(mode="after")
    def validate_voice(self) -> VoiceReplySettings:
        if self.enabled:
            raise ValueError("Voice replies are not supported by this runtime")
        if not self.enabled and self.voice_id is not None:
            raise ValueError("voice_id must be null when voice_reply is disabled")
        return self


class ImageSettings(_StrictSettings):
    mode: Literal["ignore", "fallback_reply"]
    fallback_text: str | None

    @model_validator(mode="after")
    def validate_image(self) -> ImageSettings:
        _validate_fallback(self.mode, self.fallback_text)
        return self


class VideoSettings(_StrictSettings):
    mode: Literal["ignore", "fallback_reply"]
    fallback_text: str | None

    @model_validator(mode="after")
    def validate_video(self) -> VideoSettings:
        _validate_fallback(self.mode, self.fallback_text)
        return self


class FileSettings(_StrictSettings):
    pdf_processing: bool
    unsupported_action: Literal["ignore", "fallback_reply"]
    fallback_text: str | None

    @model_validator(mode="after")
    def validate_files(self) -> FileSettings:
        if self.pdf_processing:
            raise ValueError("PDF processing is not supported by this runtime")
        _validate_fallback(self.unsupported_action, self.fallback_text)
        return self


class MediaSettings(_StrictSettings):
    audio: AudioSettings
    voice_reply: VoiceReplySettings
    image: ImageSettings
    video: VideoSettings
    files: FileSettings


class DialogSettingsV1(_StrictSettings):
    schema_version: Literal[1]
    history: HistorySettings
    operator: OperatorSettings
    inbound_buffer: InboundBufferSettings
    outbound_splitting: OutboundSplittingSettings
    schedule: ScheduleSettings
    media: MediaSettings


def _is_clock_time(value: str) -> bool:
    return bool(re.fullmatch(r"(?:[01]\d|2[0-3]):[0-5]\d", value))


def _validate_fallback(mode: str, fallback_text: str | None) -> None:
    if mode == "fallback_reply":
        if fallback_text is None or not fallback_text.strip():
            raise ValueError("fallback_text is required when fallback action is fallback_reply")
    elif fallback_text is not None:
        raise ValueError("fallback_text must be null unless fallback action is fallback_reply")


def is_within_schedule(
    settings: ScheduleSettings,
    *,
    now: datetime,
    project_timezone: str,
) -> bool:
    if not settings.enabled:
        return True
    if now.tzinfo is None or now.utcoffset() is None:
        raise ValueError("now must be timezone-aware")
    timezone_name = settings.timezone or project_timezone
    local_now = now.astimezone(ZoneInfo(timezone_name))
    weekday = local_now.strftime("%A").lower()
    if weekday not in settings.days_of_week:
        return False
    local_time = local_now.timetz().replace(tzinfo=None)
    return any(
        time.fromisoformat(interval.start) <= local_time < time.fromisoformat(interval.end)
        for interval in settings.work_intervals
    )


def contains_any_phrase(text: str, phrases: list[str]) -> bool:
    normalized_text = text.casefold()
    return any(phrase.casefold() in normalized_text for phrase in phrases)


def split_outbound_texts(
    texts: tuple[str, ...],
    settings: OutboundSplittingSettings,
) -> tuple[str, ...]:
    if not settings.enabled:
        return texts

    chunks: list[str] = []
    for text in texts:
        if settings.split_mode == "double_newline":
            parts = re.split(r"\n\s*\n+", text)
        elif settings.split_mode == "single_newline":
            parts = re.split(r"\n+", text)
        elif settings.split_mode == "custom_separator":
            parts = text.split(settings.custom_separator or "")
        else:
            sentences = [
                sentence.strip()
                for sentence in re.split(r"(?<=[.!?])\s+|\n+", text)
                if sentence.strip()
            ]
            parts = [
                " ".join(sentences[index : index + settings.sentences_per_message])
                for index in range(0, len(sentences), settings.sentences_per_message)
            ]
        chunks.extend(part.strip() for part in parts if part.strip())
    return tuple(chunks)


def outbound_delay_seconds(
    settings: OutboundSplittingSettings,
    *,
    text: str,
    seed: str,
) -> int:
    if not settings.enabled or settings.delay_mode == "none":
        return 0
    if settings.delay_mode == "fixed":
        return settings.fixed_delay_seconds
    if settings.delay_mode == "text_length":
        return min(
            settings.max_delay_seconds,
            ceil(len(text) / 100 * settings.seconds_per_100_characters),
        )
    span = settings.random_delay_max_seconds - settings.random_delay_min_seconds + 1
    offset = int.from_bytes(sha256(seed.encode("utf-8")).digest()[:8], "big") % span
    return settings.random_delay_min_seconds + offset


DEFAULT_DIALOG_SETTINGS: dict[str, object] = {
    "schema_version": 1,
    "history": {"max_messages": 20, "max_tokens": 10000, "max_age_seconds": 3600},
    "operator": {
        "pause_on_operator_message": True,
        "ignore_first_operator_message": False,
        "auto_resume_after_seconds": None,
        "exclude_phrases": [],
        "stop_phrases": [],
        "resume_phrases": [],
        "handoff": {
            "accept_timeout_seconds": 30,
            "search_window_minutes": 5,
            "after_missed_action": "resume_on_unmatched",
        },
    },
    "inbound_buffer": {"enabled": True, "quiet_period_seconds": 10},
    "outbound_splitting": {
        "enabled": True,
        "split_mode": "single_newline",
        "sentences_per_message": 3,
        "custom_separator": None,
        "delay_mode": "fixed",
        "fixed_delay_seconds": 4,
        "random_delay_min_seconds": 1,
        "random_delay_max_seconds": 5,
        "seconds_per_100_characters": 1,
        "max_delay_seconds": 30,
        "interrupt_on_customer_message": True,
    },
    "schedule": {
        "enabled": True,
        "timezone": None,
        "days_of_week": ["monday", "tuesday", "wednesday", "thursday", "friday"],
        "work_intervals": [{"start": "08:00", "end": "20:00"}],
    },
    "media": {
        "audio": {
            "mode": "fallback_reply",
            "transcription_model_id": None,
            "transcribe_operator_audio": False,
            "fallback_text": "Пожалуйста, отправьте голосовое сообщение текстом.",
        },
        "voice_reply": {"enabled": False, "voice_id": None},
        "image": {
            "mode": "fallback_reply",
            "fallback_text": "Пожалуйста, опишите изображение текстом.",
        },
        "video": {
            "mode": "fallback_reply",
            "fallback_text": "Пожалуйста, опишите видео текстом.",
        },
        "files": {
            "pdf_processing": False,
            "unsupported_action": "fallback_reply",
            "fallback_text": "К сожалению, я не могу обработать этот файл.",
        },
    },
}

BUYER_CONTEXT_TTL = timedelta(minutes=30)


class BuyerContext(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    purpose: Literal["buyer_chat"] = "buyer_chat"
    account_id: str
    project_id: str
    channel_id: str
    external_chat_id: str
    external_user_id: str
    customer_id: str
    collection_id: str
    identity_id: str
    session_id: str
    schema_version: Literal["contacts-v1"] = "contacts-v1"
    schema_revision: int = Field(ge=1)
    dialog_generation: int = Field(ge=0)
    jti: str


class CollectionSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    schema_version: Literal["contacts-v1"] = "contacts-v1"
    phone_default_region: str | None = Field(default=None, pattern=r"^[A-Z]{2}$")
    consent_version: str | None = Field(default=None, min_length=1, max_length=100)
    consent_text: str | None = Field(default=None, min_length=1, max_length=20000)

    @field_validator("phone_default_region")
    @classmethod
    def region(cls, value: str | None) -> str | None:
        if value is not None and value not in phonenumbers.SUPPORTED_REGIONS:
            raise ValueError("An ISO phone region is required")
        return value

    @field_validator("consent_version", "consent_text")
    @classmethod
    def safe_text(cls, value: str | None) -> str | None:
        if value is not None:
            value = value.strip()
            if not value or any(
                unicodedata.category(char) == "Cc" and char not in "\r\n\t" for char in value
            ):
                raise ValueError("Text must be nonempty and contain no control characters")
        return value

    @field_validator("consent_version")
    @classmethod
    def safe_version(cls, value: str | None) -> str | None:
        if value is not None and any(unicodedata.category(char) == "Cc" for char in value):
            raise ValueError("Consent version must contain no control characters")
        return value

    @model_validator(mode="after")
    def consent_pair(self) -> CollectionSettings:
        if (self.consent_version is None) != (self.consent_text is None):
            raise ValueError("Consent version and text must be supplied together")
        return self


class ConsentUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    version: str = Field(min_length=1, max_length=100)
    text: str = Field(min_length=1, max_length=20000)

    @model_validator(mode="after")
    def valid_text(self) -> ConsentUpdate:
        normalized = CollectionSettings(consent_version=self.version, consent_text=self.text)
        self.version = normalized.consent_version
        self.text = normalized.consent_text
        return self


class CollectionSettingsPatch(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    phone_default_region: str | None = Field(default=None, pattern=r"^[A-Z]{2}$")
    consent: ConsentUpdate | None = None

    @model_validator(mode="after")
    def valid_patch(self) -> CollectionSettingsPatch:
        CollectionSettings(phone_default_region=self.phone_default_region)
        if "consent" in self.model_fields_set and self.consent is None:
            raise ValueError("Consent cannot be removed by PATCH")
        if not self.model_fields_set:
            raise ValueError("At least one setting is required")
        return self


class StoredCollectionSettings(CollectionSettings):
    revision: int = Field(default=1, ge=1)

    @property
    def configured(self) -> bool:
        return self.consent_version is not None and self.consent_text is not None


QUESTIONS = {
    "name": "Как к вам обращаться?",
    "phone": "Укажите номер телефона с кодом страны, например +7 999 123-45-67.",
    "email": "Укажите email; для пропуска нажмите «Пропустить» или отправьте «Пропустить email».",
    "consent": "Подтвердите согласие на обработку контактных данных: «Согласен» или «Не согласен».",
}


def form_description(settings: StoredCollectionSettings) -> dict[str, object]:
    """An explicit allowlist keeps unrelated project settings out of the public DTO."""
    return {
        "schema_version": settings.schema_version,
        "schema_revision": settings.revision,
        "fields": [
            {"name": "name", "required": True, "min_length": 1, "max_length": 160},
            {"name": "phone", "required": True, "max_length": 64, "format": "phone"},
            {
                "name": "email",
                "required": False,
                "max_length": 254,
                "format": "email",
                "skip_action": "skip",
                "skip_label": "Пропустить",
            },
        ],
        "phone_default_region": settings.phone_default_region,
        "consent": {
            "version": settings.consent_version,
            "text": settings.consent_text,
            "format": "plain_text",
            "required": True,
        },
    }
