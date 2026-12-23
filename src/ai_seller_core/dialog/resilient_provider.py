from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable
from time import monotonic

from ai_seller_core.dialog.embedding_provider import (
    EmbeddingProvider,
    EmbeddingResult,
)
from ai_seller_core.dialog.provider_errors import (
    LLMProviderAmbiguousError,
    LLMProviderCallError,
    LLMProviderCircuitOpenError,
    LLMProviderTemporaryError,
)
from ai_seller_core.dialog.runtime import LLMProvider, ModelTurn


class CircuitBreaker:
    def __init__(
        self,
        *,
        failure_threshold: int = 3,
        recovery_seconds: float = 30.0,
    ) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be positive")
        if recovery_seconds <= 0:
            raise ValueError("recovery_seconds must be positive")
        self._failure_threshold = failure_threshold
        self._recovery_seconds = recovery_seconds
        self._consecutive_failures = 0
        self._opened_at: float | None = None
        self._half_open_probe_running = False
        self._lock = asyncio.Lock()

    async def before_call(self) -> None:
        async with self._lock:
            if self._opened_at is None:
                return
            elapsed = monotonic() - self._opened_at
            if elapsed < self._recovery_seconds:
                raise LLMProviderCircuitOpenError("LLM provider circuit is open")
            if self._half_open_probe_running:
                raise LLMProviderCircuitOpenError(
                    "LLM provider circuit recovery probe is already running"
                )
            self._half_open_probe_running = True

    async def after_success(self) -> None:
        async with self._lock:
            self._consecutive_failures = 0
            self._opened_at = None
            self._half_open_probe_running = False

    async def after_failure(self) -> None:
        async with self._lock:
            self._consecutive_failures += 1
            self._half_open_probe_running = False
            if self._consecutive_failures >= self._failure_threshold:
                self._opened_at = monotonic()

    async def after_ambiguous(self) -> None:
        async with self._lock:
            self._half_open_probe_running = False
            if self._opened_at is not None:
                self._opened_at = monotonic()

    async def after_definitive_rejection(self) -> None:
        async with self._lock:
            self._half_open_probe_running = False
            if self._opened_at is not None:
                self._opened_at = monotonic()


class ResilientLLMProvider:
    def __init__(
        self,
        provider: LLMProvider,
        *,
        circuit_breaker: CircuitBreaker | None = None,
        temporary_retries: int = 1,
        retry_delay_seconds: float = 0.2,
    ) -> None:
        if temporary_retries < 0:
            raise ValueError("temporary_retries must not be negative")
        if retry_delay_seconds < 0:
            raise ValueError("retry_delay_seconds must not be negative")
        self._provider = provider
        self._circuit_breaker = circuit_breaker or CircuitBreaker()
        self._temporary_retries = temporary_retries
        self._retry_delay_seconds = retry_delay_seconds

    @property
    def maximum_output_tokens(self) -> int | None:
        return getattr(self._provider, "maximum_output_tokens", None)

    @property
    def model_id(self) -> str | None:
        return getattr(self._provider, "model_id", None)

    @property
    def model_settings(self) -> dict[str, object] | None:
        return getattr(self._provider, "model_settings", None)

    @property
    def count_request(self) -> Callable[..., Awaitable[object]] | None:
        counter = getattr(self._provider, "count_request", None)
        if not callable(counter):
            return None
        return counter

    @property
    def ensure_model_available(self) -> Callable[..., Awaitable[object]] | None:
        validator = getattr(self._provider, "ensure_model_available", None)
        return validator if callable(validator) else None

    @property
    def supports_structured_output(self) -> bool:
        return bool(getattr(self._provider, "supports_structured_output", False))

    def build_structured_output_response_format(
        self, schema: dict[str, object]
    ) -> dict[str, object]:
        builder = getattr(self._provider, "build_structured_output_response_format", None)
        if callable(builder):
            return builder(schema)
        return {"type": "json_object"}

    async def generate(
        self,
        *,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
        response_format: dict[str, object] | None = None,
    ) -> ModelTurn:
        await self._circuit_breaker.before_call()
        for attempt in range(self._temporary_retries + 1):
            try:
                if response_format is None:
                    turn = await self._provider.generate(
                        messages=messages,
                        tools=tools,
                    )
                else:
                    turn = await self._provider.generate(
                        messages=messages,
                        tools=tools,
                        response_format=response_format,
                    )
            except LLMProviderTemporaryError:
                if attempt == self._temporary_retries:
                    await self._circuit_breaker.after_failure()
                    raise
                if self._retry_delay_seconds:
                    await asyncio.sleep(self._retry_delay_seconds)
            except LLMProviderAmbiguousError:
                await self._circuit_breaker.after_ambiguous()
                raise
            except LLMProviderCallError:
                await self._circuit_breaker.after_definitive_rejection()
                raise
            else:
                await self._circuit_breaker.after_success()
                return turn
        raise AssertionError("unreachable")


class ResilientEmbeddingProvider:
    def __init__(
        self,
        provider: EmbeddingProvider,
        *,
        circuit_breaker: CircuitBreaker | None = None,
        temporary_retries: int = 1,
        retry_delay_seconds: float = 0.2,
    ) -> None:
        if temporary_retries < 0:
            raise ValueError("temporary_retries must not be negative")
        if retry_delay_seconds < 0:
            raise ValueError("retry_delay_seconds must not be negative")
        self._provider = provider
        self._circuit_breaker = circuit_breaker or CircuitBreaker()
        self._temporary_retries = temporary_retries
        self._retry_delay_seconds = retry_delay_seconds

    async def embed(self, *, texts: list[str]) -> EmbeddingResult:
        await self._circuit_breaker.before_call()
        for attempt in range(self._temporary_retries + 1):
            try:
                result = await self._provider.embed(texts=texts)
            except LLMProviderTemporaryError:
                if attempt == self._temporary_retries:
                    await self._circuit_breaker.after_failure()
                    raise
                if self._retry_delay_seconds:
                    await asyncio.sleep(self._retry_delay_seconds)
            except LLMProviderAmbiguousError:
                await self._circuit_breaker.after_ambiguous()
                raise
            except LLMProviderCallError:
                await self._circuit_breaker.after_definitive_rejection()
                raise
            else:
                await self._circuit_breaker.after_success()
                return result
        raise AssertionError("unreachable")
