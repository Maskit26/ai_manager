from __future__ import annotations

from collections.abc import Mapping
from dataclasses import dataclass
from decimal import Decimal
from typing import Protocol

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator


class ModelSettingsError(ValueError):
    retryable = False
    code = "model_settings_invalid"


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


class InputTokenEstimate(int):
    """Length estimate for trimming; billing must reserve the model's context bound."""


class TokenCounter(Protocol):
    async def count_request(
        self,
        *,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
        response_format: dict[str, object] | None = None,
    ) -> int: ...


class TokenCounterConfigurationError(RuntimeError):
    retryable = False
    code = "token_counter_not_configured"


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
    maximum_input_tokens: int | None = None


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
    if "temperature" in raw and capabilities.get("temperature") is False:
        raise ModelSettingsError("The selected model does not support temperature")
    return settings.model_dump()


def infer_model_capabilities(metadata: Mapping[str, object]) -> dict[str, object]:
    """Read advertised capabilities without assuming a provider or a model ID."""
    capabilities: dict[str, object] = {}
    providers = metadata.get("providers")
    sources = (
        [item for item in providers if isinstance(item, Mapping) and item.get("status") == "live"]
        if isinstance(providers, list)
        else [metadata]
    )
    windows = [
        source.get("context_window_tokens", source.get("context_length")) for source in sources
    ]
    if windows and all(
        isinstance(window, int) and not isinstance(window, bool) and window > 0
        for window in windows
    ):
        capabilities["context_window_tokens"] = min(windows)
    for capability, advertised in (("tools", "supports_tools"), ("temperature", "temperature")):
        values = []
        for source in sources:
            value = source.get(advertised)
            parameters = source.get("supported_parameters")
            if not isinstance(value, bool) and isinstance(parameters, list):
                value = capability in parameters
            values.append(value)
        if values and all(isinstance(value, bool) for value in values):
            capabilities[capability] = all(values)
    architecture = metadata.get("architecture")
    modalities = architecture.get("output_modalities") if isinstance(architecture, Mapping) else []
    if (
        metadata.get("type") in ("embedder", "embedding", "embeddings")
        or metadata.get("task") in ("feature-extraction", "text-embedding")
        or isinstance(modalities, list)
        and "embeddings" in modalities
    ):
        capabilities["embeddings"] = True
    advertised_capabilities = metadata.get("capabilities")
    if isinstance(advertised_capabilities, Mapping):
        for key in ("tools", "temperature", "embeddings"):
            if isinstance(advertised_capabilities.get(key), bool):
                capabilities.setdefault(key, advertised_capabilities[key])
        window = advertised_capabilities.get("context_window_tokens")
        if isinstance(window, int) and not isinstance(window, bool) and window > 0:
            capabilities.setdefault("context_window_tokens", window)
    return capabilities
