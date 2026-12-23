from __future__ import annotations

import math
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Protocol

from ai_seller_core.dialog.provider_errors import LLMProviderAmbiguousError


@dataclass(frozen=True)
class EmbeddingResult:
    vectors: tuple[tuple[float, ...], ...]
    input_tokens: int


class EmbeddingProvider(Protocol):
    @property
    def model_id(self) -> str | None: ...

    async def embed(self, *, texts: list[str]) -> EmbeddingResult: ...


def _parse_embedding(payload: object, *, expected_count: int) -> EmbeddingResult:
    if not isinstance(payload, Mapping):
        raise LLMProviderAmbiguousError("Embedding response must be an object")
    data = payload.get("data")
    usage = payload.get("usage")
    if not isinstance(data, list) or not data:
        raise LLMProviderAmbiguousError("Embedding response has invalid data")
    indexed_vectors: list[tuple[int, tuple[float, ...]]] = []
    for item in data:
        if not isinstance(item, Mapping):
            raise LLMProviderAmbiguousError("Embedding response has invalid vector data")
        index = item.get("index")
        if (
            isinstance(index, bool)
            or not isinstance(index, int)
            or not isinstance(item.get("embedding"), list)
        ):
            raise LLMProviderAmbiguousError("Embedding response has invalid vector data")
        vector = item["embedding"]
        if any(
            isinstance(value, bool)
            or not isinstance(value, (int, float))
            or not math.isfinite(value)
            for value in vector
        ):
            raise LLMProviderAmbiguousError("Embedding vector must contain finite numbers")
        indexed_vectors.append((index, tuple(float(value) for value in vector)))
    indexed_vectors.sort()
    if [index for index, _ in indexed_vectors] != list(range(expected_count)):
        raise LLMProviderAmbiguousError(
            "Embedding response does not match the requested input count"
        )
    vectors = tuple(vector for _, vector in indexed_vectors)
    if usage is None:
        # GigaChat reports usage for each input rather than a top-level aggregate.
        total = 0
        for item in data:
            item_usage = item.get("usage")
            tokens = item_usage.get("prompt_tokens") if isinstance(item_usage, Mapping) else None
            if isinstance(tokens, bool) or not isinstance(tokens, int) or tokens < 0:
                raise LLMProviderAmbiguousError("Embedding response omitted valid per-input usage")
            total += tokens
        return EmbeddingResult(vectors=vectors, input_tokens=total)
    if not isinstance(usage, Mapping):
        raise LLMProviderAmbiguousError("Embedding response omitted token usage")
    input_tokens = usage.get("prompt_tokens")
    if isinstance(input_tokens, bool) or not isinstance(input_tokens, int) or input_tokens < 0:
        raise LLMProviderAmbiguousError("Embedding response has invalid token usage")
    return EmbeddingResult(vectors=vectors, input_tokens=input_tokens)
