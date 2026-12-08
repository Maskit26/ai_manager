from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol

import httpx
from pydantic import SecretStr

from ai_seller_core.core.config import Settings
from ai_seller_core.dialog.provider_errors import (
    LLMProviderAmbiguousError,
    LLMProviderCallError,
    LLMProviderTemporaryError,
)
from ai_seller_core.persistence.safe_json import redact_sensitive_data


@dataclass(frozen=True)
class EmbeddingResult:
    vectors: tuple[tuple[float, ...], ...]
    input_tokens: int


class EmbeddingProvider(Protocol):
    @property
    def model_id(self) -> str: ...

    async def embed(self, *, texts: list[str]) -> EmbeddingResult: ...


class BegetEmbeddingProvider:
    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        base_url: str,
        api_key: SecretStr,
        model_id: str,
        timeout_seconds: float = 30.0,
    ) -> None:
        if not base_url.startswith("https://"):
            raise ValueError("Beget embedding base URL must use HTTPS")
        if not model_id.strip():
            raise ValueError("Beget embedding model ID must not be empty")
        self._client = client
        self._endpoint = f"{base_url.rstrip('/')}/embeddings"
        self._api_key = api_key
        self._model_id = model_id.strip()
        self._timeout_seconds = timeout_seconds

    @property
    def model_id(self) -> str:
        return self._model_id

    @classmethod
    def from_settings(
        cls,
        *,
        client: httpx.AsyncClient,
        settings: Settings,
    ) -> BegetEmbeddingProvider:
        if settings.beget_api_key is None:
            raise ValueError("BEGET_API_KEY is not configured")
        if settings.beget_embedding_model_id is None:
            raise ValueError("BEGET_EMBEDDING_MODEL_ID is not configured")
        return cls(
            client=client,
            base_url=str(settings.beget_base_url),
            api_key=settings.beget_api_key,
            model_id=settings.beget_embedding_model_id,
            timeout_seconds=settings.beget_timeout_seconds,
        )

    async def embed(self, *, texts: list[str]) -> EmbeddingResult:
        if not texts or any(not isinstance(text, str) for text in texts):
            raise ValueError("Embedding texts must be a non-empty string list")
        safe_texts = redact_sensitive_data(texts, mask_personal_data=True)
        if not isinstance(safe_texts, list) or not all(
            isinstance(text, str) for text in safe_texts
        ):
            raise TypeError("Embedding texts must remain a string list after redaction")
        try:
            response = await self._client.post(
                self._endpoint,
                headers={
                    "Authorization": f"Bearer {self._api_key.get_secret_value()}",
                    "Accept": "application/json",
                    "Content-Type": "application/json",
                },
                json={"model": self._model_id, "input": safe_texts},
                timeout=self._timeout_seconds,
            )
        except httpx.TransportError as exc:
            raise LLMProviderAmbiguousError(
                "Beget embedding outcome is unknown after a transport failure"
            ) from exc

        if response.status_code in (202, 408):
            raise LLMProviderAmbiguousError(f"Beget embedding returned HTTP {response.status_code}")
        if response.status_code == 429:
            raise LLMProviderTemporaryError(
                "Beget embedding request was rate-limited with HTTP 429"
            )
        if 400 <= response.status_code < 500:
            raise LLMProviderCallError(
                f"Beget rejected the embedding request with HTTP {response.status_code}"
            )
        if not 200 <= response.status_code < 300:
            raise LLMProviderAmbiguousError(f"Beget embedding returned HTTP {response.status_code}")

        try:
            payload = response.json()
        except ValueError as exc:
            raise LLMProviderAmbiguousError(
                "Beget returned an unreadable embedding response"
            ) from exc
        return _parse_embedding(payload, expected_count=len(texts))


def _parse_embedding(payload: object, *, expected_count: int) -> EmbeddingResult:
    if not isinstance(payload, Mapping):
        raise LLMProviderAmbiguousError("Beget embedding response must be an object")
    data = payload.get("data")
    usage = payload.get("usage")
    if not isinstance(data, list) or not data:
        raise LLMProviderAmbiguousError("Beget embedding response has invalid data")
    indexed_vectors: list[tuple[int, tuple[float, ...]]] = []
    for item in data:
        if not isinstance(item, Mapping):
            raise LLMProviderAmbiguousError("Beget embedding response has invalid vector data")
        index = item.get("index")
        if (
            isinstance(index, bool)
            or not isinstance(index, int)
            or not isinstance(item.get("embedding"), list)
        ):
            raise LLMProviderAmbiguousError("Beget embedding response has invalid vector data")
        vector = item["embedding"]
        if any(
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
            for value in vector
        ):
            raise LLMProviderAmbiguousError("Beget embedding vector must contain finite numbers")
        indexed_vectors.append((index, tuple(float(value) for value in vector)))
    indexed_vectors.sort()
    if [index for index, _ in indexed_vectors] != list(range(expected_count)):
        raise LLMProviderAmbiguousError(
            "Beget embedding response does not match the requested input count"
        )
    vectors = tuple(vector for _, vector in indexed_vectors)
    if not isinstance(usage, Mapping):
        raise LLMProviderAmbiguousError("Beget embedding response omitted token usage")
    input_tokens = usage.get("prompt_tokens")
    if isinstance(input_tokens, bool) or not isinstance(input_tokens, int) or input_tokens < 0:
        raise LLMProviderAmbiguousError("Beget embedding response has invalid token usage")
    return EmbeddingResult(vectors=vectors, input_tokens=input_tokens)
