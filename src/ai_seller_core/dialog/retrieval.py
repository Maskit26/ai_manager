"""Per-answer retrieval policy shared by production, test-chat and both data sources."""

from __future__ import annotations

import asyncio
import hashlib
import json
import logging
from collections.abc import Awaitable, Callable, Collection
from contextlib import asynccontextmanager
from contextvars import ContextVar
from copy import deepcopy
from dataclasses import dataclass, field
from decimal import Decimal
from functools import wraps
from uuid import uuid4

from ai_seller_core.scenarios.config import RagSettings

RETRIEVAL_SOURCES = {
    "knowledge.search": "knowledge",
    "search_products": "prices",
    "get_product": "prices",
}


class RetrievalBudgetExceeded(ValueError):
    retryable = False
    code = "rag_budget_exhausted"


class RetrievalSnapshotChanged(RetrievalBudgetExceeded):
    code = "rag_snapshot_changed"


def _canonical(value: object) -> str:
    def decimal_value(item):
        if isinstance(item, Decimal):
            return str(item)
        raise TypeError(f"Unsupported retrieval key type: {type(item).__name__}")

    return json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), default=decimal_value
    )


@dataclass
class RetrievalResponse:
    response_id: str
    policy: RagSettings = field(default_factory=RagSettings)
    explicit_policy: bool = False
    mode_resolved: bool = False
    searches: dict[str, str] = field(default_factory=dict)
    lookups: set[str] = field(default_factory=set)
    cache: dict[str, object] = field(default_factory=dict)
    cache_versions: dict[str, str] = field(default_factory=dict)
    maximum_cost: Decimal = Decimal("0")
    actual_cost: Decimal = Decimal("0")
    cache_hits: int = 0
    denied_calls: int = 0
    snapshot_changes: int = 0
    context_tokens_used: int = 0
    context_truncated: bool = False
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def budget_guard(self, _session, maximum_cost: Decimal) -> None:
        # Keep maximum exposure even on failure/ambiguous provider outcomes.
        if self.maximum_cost + maximum_cost > self.policy.max_cost_dancoin:
            self.denied_calls += 1
            raise RetrievalBudgetExceeded("Retrieval cost budget exhausted")
        self.maximum_cost += maximum_cost

    def operation_id(self, source: str, key: str) -> str:
        return hashlib.sha256(_canonical([self.response_id, source, key]).encode()).hexdigest()

    def budget_guard_for(self, source: str):
        async def guard(session, maximum_cost):
            # Fixed source shares also bound exposure after a process restart.
            share = self.policy.max_cost_dancoin / max(1, len(self.policy.sources))
            if source not in self.policy.sources or maximum_cost > share:
                self.denied_calls += 1
                raise RetrievalBudgetExceeded("Retrieval source cost budget exhausted")
            await self.budget_guard(session, maximum_cost)

        return guard


_response: ContextVar[RetrievalResponse | None] = ContextVar("retrieval_response", default=None)
_sources: ContextVar[frozenset[str] | None] = ContextVar("retrieval_sources", default=None)


def current_retrieval() -> RetrievalResponse | None:
    return _response.get()


def retrieval_response(function):
    """Nested nodes reuse one response scope; concurrent dialogs never share it."""

    @wraps(function)
    async def wrapped(self, *args, **kwargs):
        if _response.get() is not None:
            return await function(self, *args, **kwargs)
        message = args[-1] if args else None
        response_id = kwargs.get("correlation_id") or getattr(message, "correlation_id", "")
        raw_policy = getattr(self, "_rag_settings", None)
        response = RetrievalResponse(
            response_id=str(response_id or uuid4()),
            policy=RagSettings.model_validate(raw_policy or {}),
            explicit_policy=raw_policy is not None,
        )
        token = _response.set(response)
        try:
            return await function(self, *args, **kwargs)
        finally:
            logging.getLogger(__name__).info(
                "Retrieval response budget",
                extra={
                    "correlation_id": response.response_id,
                    "rag_mode": response.policy.mode,
                    "rag_search_count": len(response.searches),
                    "rag_search_sources": sorted(response.searches),
                    "rag_product_lookup_count": len(response.lookups),
                    "rag_cache_hits": response.cache_hits,
                    "rag_denied_calls": response.denied_calls,
                    "rag_snapshot_changes": response.snapshot_changes,
                    "rag_max_search_calls": response.policy.max_search_calls,
                    "rag_max_cost_dancoin": str(response.policy.max_cost_dancoin),
                    "rag_reserved_cost_dancoin": str(response.maximum_cost),
                    "rag_actual_cost_dancoin": str(response.actual_cost),
                    "rag_context_token_budget": response.policy.context_token_budget,
                    "rag_context_tokens_used": response.context_tokens_used,
                    "rag_context_truncated": response.context_truncated,
                },
            )
            _response.reset(token)

    return wrapped


def retrieval_node(function):
    @wraps(function)
    async def wrapped(self, *args, **kwargs):
        response = _response.get()
        node = kwargs["node"]
        if response is not None and not response.mode_resolved:
            loader = getattr(getattr(self, "_tools", None), "rag_mode_loader", None)
            if (
                not response.explicit_policy
                and callable(loader)
                and kwargs.get("project_id")
                and kwargs.get("session_id")
                and any(name in RETRIEVAL_SOURCES for name in node.allowed_tools)
            ):
                mode = await loader(kwargs.get("project_id", ""), kwargs.get("session_id", ""))
                response.policy = response.policy.model_copy(update={"mode": mode})
            response.mode_resolved = response.explicit_policy or (
                callable(loader)
                and bool(kwargs.get("project_id"))
                and bool(kwargs.get("session_id"))
                and any(name in RETRIEVAL_SOURCES for name in node.allowed_tools)
            )
        policy = response.policy if response is not None else RagSettings()
        sources = set(policy.sources)
        if policy.mode == "on_demand":
            sources.intersection_update(node.rag_sources)
        token = _sources.set(frozenset(sources))
        try:
            return await function(self, *args, **kwargs)
        finally:
            _sources.reset(token)

    return wrapped


def allowed_retrieval_tools(names: Collection[str]) -> list[str]:
    sources = _sources.get()
    return [
        name
        for name in names
        if sources is None or name not in RETRIEVAL_SOURCES or RETRIEVAL_SOURCES[name] in sources
    ]


@asynccontextmanager
async def retrieval_call(context, tool_name: str, arguments: dict[str, object]):
    """Enforce policy at execution as well as schema advertisement."""
    response = _response.get()
    source = RETRIEVAL_SOURCES.get(tool_name)
    if response is None or source is None:
        yield None
        return
    sources = _sources.get()
    async with response.lock:
        if (
            source not in response.policy.sources
            or (sources is not None and source not in sources)
            or (response.policy.mode == "on_demand" and sources is None)
        ):
            response.denied_calls += 1
            yield {"outcome": "unavailable", "error_code": "rag_source_not_enabled"}
            return
        normalized = dict(arguments)
        if isinstance(normalized.get("query"), str):
            normalized["query"] = " ".join(normalized["query"].split()).casefold()
        key = _canonical([context.project_id, context.session_id, tool_name, normalized])
        if tool_name == "get_product":
            if key not in response.lookups:
                if len(response.lookups) >= response.policy.max_product_lookups:
                    response.denied_calls += 1
                    yield {"outcome": "unavailable", "error_code": "rag_budget_exhausted"}
                    return
                response.lookups.add(key)
        elif response.searches.get(source) != key:
            if (
                source in response.searches
                or len(response.searches) >= response.policy.max_search_calls
            ):
                response.denied_calls += 1
                yield {"outcome": "unavailable", "error_code": "rag_budget_exhausted"}
                return
            response.searches[source] = key
        yield None


async def reuse_retrieval(
    key: object, load: Callable[[], Awaitable[object]], *, source: str | None = None
):
    """Cache query vectors/ranking only; callers must reload authorized rows from SQL."""
    response = _response.get()
    if response is None:
        return await load()
    cache_key = _canonical(key)
    if source is not None:
        previous = response.cache_versions.setdefault(source, cache_key)
        if previous != cache_key:
            response.snapshot_changes += 1
            raise RetrievalSnapshotChanged("Retrieval snapshot changed within this answer")
    if cache_key in response.cache:
        response.cache_hits += 1
        return deepcopy(response.cache[cache_key])
    value = await load()
    response.cache[cache_key] = deepcopy(value)
    return value


class RetrievalSearchIndex:
    """Reuse price ranking pages while the existing pipeline revalidates SQL cards."""

    def __init__(self, index):
        self._index = index

    def __getattr__(self, name):
        return getattr(self._index, name)

    async def search_catalog_documents(self, **kwargs):
        key = {name: value for name, value in kwargs.items() if name != "vector"}
        key["query"] = " ".join(str(key.get("query", "")).split()).casefold()
        return await reuse_retrieval(
            ["prices-index", key],
            lambda: self._index.search_catalog_documents(**kwargs),
            source=f"prices-index:{kwargs.get('offset', 0)}",
        )


def bounded_retrieval_context(result: dict[str, object], remaining: int):
    """Use UTF-8 bytes as a conservative token bound; retain complete source items."""
    bounded = deepcopy(result)
    had_items = any(bounded.get(name) for name in ("chunks", "products"))
    response = _response.get()
    if response is not None:
        remaining = min(
            remaining, max(0, response.policy.context_token_budget - response.context_tokens_used)
        )
    while len(_canonical(bounded).encode()) > remaining:
        lists = [value for value in bounded.values() if isinstance(value, list) and value]
        if not lists:
            bounded = {"outcome": "unavailable", "error_code": "rag_context_budget_exhausted"}
            break
        max(lists, key=lambda value: len(_canonical(value))).pop()
        bounded["context_truncated"] = True
    if had_items and not any(bounded.get(name) for name in ("chunks", "products")):
        bounded = {
            "outcome": "unavailable",
            "error_code": "rag_context_budget_exhausted",
            "context_truncated": True,
        }
    size = len(_canonical(bounded).encode())
    if response is not None:
        response.context_tokens_used += min(size, remaining)
        response.context_truncated |= bool(bounded.get("context_truncated"))
    return bounded, max(0, remaining - size)
