from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Protocol

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator


class ModelSettingsError(ValueError):
    pass


class ModelSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    temperature: float = Field(ge=0, le=2)


class AgentModelSettings(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    model_id: str | None = None
    temperature: float | None = Field(default=None, ge=0, le=2)

    @field_validator("model_id")
    @classmethod
    def validate_model_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = value.strip()
        if not value:
            raise ValueError("model_id must not be empty")
        return value


class TokenCounter(Protocol):
    async def count_request(
        self,
        *,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
        response_format: dict[str, object] | None = None,
    ) -> int: ...


class TokenCounterConfigurationError(RuntimeError):
    pass


class TokenCounterRegistry:
    def __init__(self) -> None:
        self._counters: dict[str, TokenCounter] = {}

    def register(self, model_id: str, counter: TokenCounter) -> None:
        if not model_id.strip():
            raise TokenCounterConfigurationError("model_id must not be empty")
        self._counters[model_id] = counter

    def get(self, model_id: str) -> TokenCounter:
        counter = self._counters.get(model_id)
        if counter is None:
            raise TokenCounterConfigurationError(
                f"Exact token counter is not configured for model {model_id!r}"
            )
        return counter


class EmbeddingTokenCounter(Protocol):
    def count_texts(self, *, texts: list[str]) -> int: ...


class EmbeddingTokenCounterRegistry:
    def __init__(self) -> None:
        self._counters: dict[str, EmbeddingTokenCounter] = {}

    def register(self, model_id: str, counter: EmbeddingTokenCounter) -> None:
        if not model_id.strip():
            raise TokenCounterConfigurationError("model_id must not be empty")
        self._counters[model_id] = counter

    def get(self, model_id: str) -> EmbeddingTokenCounter:
        counter = self._counters.get(model_id)
        if counter is None:
            raise TokenCounterConfigurationError(
                f"Exact embedding token counter is not configured for model {model_id!r}"
            )
        return counter


@dataclass(frozen=True)
class ValidatedModel:
    model_id: str
    price_version: int
    settings: dict[str, object]
    maximum_output_tokens: int
    input_price_per_1k: Decimal
    output_price_per_1k: Decimal
    input_tokens: int
    maximum_cost: Decimal


def validate_model_settings(
    value: Mapping[str, object] | None,
    *,
    capabilities: Mapping[str, object],
) -> dict[str, object]:
    raw = dict(value or {})
    if not raw:
        return {}
    try:
        settings = ModelSettings.model_validate(raw)
    except ValidationError as exc:
        details = "; ".join(
            f"{'.'.join(str(part) for part in error['loc'])}: {error['msg']}"
            for error in exc.errors(include_input=False)
        )
        raise ModelSettingsError(f"Invalid model settings: {details}") from exc
    if "temperature" in raw and capabilities.get("temperature") is not True:
        raise ModelSettingsError("The selected model does not support temperature")
    return settings.model_dump()
