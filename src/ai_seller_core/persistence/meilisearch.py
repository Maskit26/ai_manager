"""Private Meilisearch transport. Tenant filters are constructed only here."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
from contextlib import asynccontextmanager

import httpx

from ai_seller_core.core.config import Settings
from ai_seller_core.persistence.search_index import (
    SearchIndexCleanupError,
    SearchIndexOperationError,
)

FILTERABLE = ["project_id", "generation_id", "object_type"]
MAX_BATCH_BYTES = 8 * 1024 * 1024


def embedding_space(model_id: str, model_version: int, dimension: int) -> str:
    if not model_id or isinstance(model_version, bool) or model_version < 1:
        raise ValueError("Invalid embedding model identity")
    if dimension < 1:
        raise ValueError("Invalid embedding dimension")
    identity = json.dumps([model_id, model_version, dimension, "text-v1"])
    return "space_" + hashlib.sha256(identity.encode()).hexdigest()[:32]


def _scope(project_id: str, generation_id: str | None = None) -> str:
    if not isinstance(project_id, str) or not project_id.strip():
        raise ValueError("A trusted project scope is required")
    clauses = [f"project_id = {json.dumps(project_id)}"]
    if generation_id is not None:
        if not generation_id.strip():
            raise ValueError("A trusted generation scope is required")
        clauses += [f"generation_id = {json.dumps(generation_id)}", 'object_type = "kb_chunk"']
    return " AND ".join(clauses)


def _vector(vector: object) -> list[float]:
    if not isinstance(vector, (list, tuple)) or not vector:
        raise ValueError("A nonempty finite vector is required")
    if any(isinstance(v, bool) or not isinstance(v, (int, float)) for v in vector):
        raise ValueError("Vector must contain numbers")
    result = [float(v) for v in vector]
    if not all(math.isfinite(v) for v in result) or not any(result):
        raise ValueError("Vector must be finite and nonzero")
    return result


class MeilisearchIndex:
    def __init__(self, client: httpx.AsyncClient, settings: Settings):
        self.client = client
        self.settings = settings
        self.products = settings.meilisearch_index_products
        self.knowledge = settings.meilisearch_index_kb_chunks
        self._settings_lock = asyncio.Lock()

    async def _request(self, method: str, path: str, *, body=None, search=False, params=None):
        key = (
            self.settings.meilisearch_search_api_key
            if search and self.settings.meilisearch_search_api_key is not None
            else self.settings.meilisearch_api_key
        )
        if key is None:
            raise SearchIndexOperationError("Search index is not configured")
        try:
            response = await self.client.request(
                method, path, json=body, params=params,
                headers={"Authorization": f"Bearer {key.get_secret_value()}"},
            )
            response.raise_for_status()
            data = response.json()
            if not isinstance(data, dict):
                raise ValueError("Invalid search response shape")
            return data
        except (httpx.HTTPError, ValueError):
            # Do not expose engine bodies, keys, internal URL or indexed data in errors.
            raise SearchIndexOperationError("Search index request failed") from None

    async def _wait(self, task):
        try:
            uid = task["taskUid"]
            if not isinstance(uid, int) or isinstance(uid, bool):
                raise ValueError
        except (KeyError, TypeError, ValueError):
            raise SearchIndexOperationError("Invalid search task receipt") from None
        deadline = (
            asyncio.get_running_loop().time() + self.settings.meilisearch_task_timeout_seconds
        )
        while asyncio.get_running_loop().time() < deadline:
            result = await self._request("GET", f"tasks/{uid}")
            if result.get("status") == "succeeded":
                return
            if result.get("status") in {"failed", "canceled"}:
                raise SearchIndexOperationError(f"Search task {uid} did not succeed")
            await asyncio.sleep(0.1)
        raise SearchIndexOperationError(f"Search task {uid} confirmation timed out")

    async def provision(self):
        """Explicit administration only; normal API/worker startup never changes settings."""
        for index in (self.products, self.knowledge):
            # GET must distinguish a missing index from permission/transport failures.
            try:
                response = await self.client.get(
                    f"indexes/{index}",
                    headers={
                        "Authorization": "Bearer "
                        + self.settings.meilisearch_api_key.get_secret_value()
                    },
                )
                data = response.json()
                if not isinstance(data, dict):
                    raise ValueError
            except (httpx.HTTPError, ValueError):
                raise SearchIndexOperationError("Cannot inspect search index") from None
            if response.status_code == 404 and data.get("code") == "index_not_found":
                await self._wait(await self._request(
                    "POST", "indexes", body={"uid": index, "primaryKey": "id"},
                ))
            elif response.status_code != 200:
                raise SearchIndexOperationError("Cannot inspect search index for provisioning")
            current = await self._request("GET", f"indexes/{index}/settings")
            filters = sorted(set(current.get("filterableAttributes", [])) | set(FILTERABLE))
            await self._wait(await self._request(
                "PATCH", f"indexes/{index}/settings", body={
                    "filterableAttributes": filters,
                    "displayedAttributes": sorted(set(
                        [] if current["displayedAttributes"] == ["*"]
                        else current["displayedAttributes"]
                    ) | {
                        "id", "chunk_id", "project_id", "generation_id", "object_type",
                    }),
                    "searchableAttributes": (
                        ["content"] if current["searchableAttributes"] == ["*"]
                        else current["searchableAttributes"]
                    ),
                },
            ))

    async def check(self) -> None:
        for index in (self.products, self.knowledge):
            current = await self._request("GET", f"indexes/{index}/settings", search=True)
            if not set(FILTERABLE) <= set(current.get("filterableAttributes", [])):
                raise SearchIndexOperationError("Search index tenant filters are not configured")

    async def _ensure_space(self, space: str, dimension: int) -> set[str]:
        async with self._settings_lock:
            current = await self._request("GET", f"indexes/{self.knowledge}/settings/embedders")
            expected = {"source": "userProvided", "dimensions": dimension}
            if space in current:
                if any(current[space].get(k) != v for k, v in expected.items()):
                    raise SearchIndexOperationError("Embedding space configuration conflicts")
                return set(current)
            if len(current) >= 128:
                raise SearchIndexOperationError("Embedding space capacity reached")
            # userProvided requires an explicit opt-out on existing documents before a
            # new space is added. Only vector metadata changes; other spaces are preserved.
            offset = 0
            while True:
                page = await self._request(
                    "GET", f"indexes/{self.knowledge}/documents",
                    params={"fields": "id", "offset": offset, "limit": 1000},
                )
                records = page.get("results")
                if not isinstance(records, list) or any(
                    not isinstance(record, dict) or not isinstance(record.get("id"), str)
                    for record in records
                ):
                    raise SearchIndexOperationError("Invalid index document listing")
                if not records:
                    break
                await self._wait(await self._request(
                    "PUT", f"indexes/{self.knowledge}/documents",
                    body=[{"id": record["id"], "_vectors": {space: None}} for record in records],
                ))
                offset += len(records)
            # PATCH only this named space. Never replace another tenant's embedder map.
            await self._wait(await self._request(
                "PATCH", f"indexes/{self.knowledge}/settings/embedders",
                body={space: expected},
            ))
            return set(current) | {space}

    async def upsert_knowledge_documents(
        self, *, project_id: str, generation_id: str, model_id: str,
        model_version: int, documents: list[dict[str, object]],
    ) -> None:
        _scope(project_id, generation_id)
        if not documents or len(documents) > 1000:
            raise ValueError("Knowledge batch must contain 1 to 1000 documents")
        output = []
        dimension = None
        for document in documents:
            payload = document.get("payload")
            if not isinstance(payload, dict) or (
                payload.get("project_id") != project_id
                or payload.get("generation_id") != generation_id
                or payload.get("object_type") != "kb_chunk"
            ):
                raise ValueError("Knowledge document is outside the trusted scope")
            vector = _vector(document.get("vector"))
            if dimension is not None and dimension != len(vector):
                raise ValueError("Embedding dimensions differ within a batch")
            dimension = len(vector)
            space = embedding_space(model_id, model_version, dimension)
            chunk_id = document.get("id")
            if not isinstance(chunk_id, str) or not chunk_id:
                raise ValueError("Chunk ID is required")
            # Hash scope into the primary key: duplicate chunk IDs across tenants cannot overwrite.
            identifier = hashlib.sha256(
                json.dumps([project_id, generation_id, chunk_id]).encode()
            ).hexdigest()
            output.append({
                "id": identifier, "chunk_id": chunk_id, "project_id": project_id,
                "generation_id": generation_id, "object_type": "kb_chunk",
                "_vectors": {space: vector},
            })
        if len(json.dumps(output).encode()) > MAX_BATCH_BYTES:
            raise ValueError("Serialized knowledge batch exceeds 8 MiB")
        spaces = await self._ensure_space(space, dimension)
        for document in output:
            selected = document["_vectors"][space]
            document["_vectors"] = {name: None for name in spaces}
            document["_vectors"][space] = selected
        if len(json.dumps(output).encode()) > MAX_BATCH_BYTES:
            raise ValueError("Serialized vector slots exceed knowledge batch limit")
        await self._wait(await self._request(
            "POST", f"indexes/{self.knowledge}/documents", body=output,
        ))

    async def search_knowledge_documents(
        self, *, project_id: str, generation_id: str, vector: list[float],
        model_id: str, model_version: int, limit: int,
    ) -> list[tuple[str, float]]:
        scope = _scope(project_id, generation_id)
        if isinstance(limit, bool) or not 1 <= limit <= 5:
            raise ValueError("Knowledge search limit must be between 1 and 5")
        vector = _vector(vector)
        space = embedding_space(model_id, model_version, len(vector))
        result = await self._request("POST", f"indexes/{self.knowledge}/search", search=True, body={
            "vector": vector, "hybrid": {"embedder": space, "semanticRatio": 1},
            "filter": scope, "limit": limit, "showRankingScore": True,
            "attributesToRetrieve": ["chunk_id", "project_id", "generation_id", "object_type"],
        })
        try:
            hits = result["hits"]
            if not isinstance(hits, list) or len(hits) > limit:
                raise ValueError
            output = []
            for hit in hits:
                if (hit["project_id"] != project_id or hit["generation_id"] != generation_id
                        or hit["object_type"] != "kb_chunk"):
                    raise ValueError
                score = float(hit["_rankingScore"])
                if not math.isfinite(score) or not isinstance(hit["chunk_id"], str):
                    raise ValueError
                output.append((hit["chunk_id"], score))
            return output
        except (KeyError, ValueError, TypeError):
            raise SearchIndexOperationError(
                "Search returned invalid or out-of-scope results"
            ) from None

    async def _delete(self, index: str, scope: str):
        try:
            await self._wait(await self._request(
                "POST", f"indexes/{index}/documents/delete", body={"filter": scope},
            ))
        except SearchIndexOperationError as error:
            raise SearchIndexCleanupError("Search index cleanup was not confirmed") from error

    async def delete_knowledge_generation(self, *, project_id: str, generation_id: str):
        await self._delete(self.knowledge, _scope(project_id, generation_id))

    async def delete_project_documents(self, project_id: str):
        scope = _scope(project_id)
        for index in (self.products, self.knowledge):
            await self._delete(index, scope)


@asynccontextmanager
async def search_index_lifespan(settings: Settings):
    if settings.meilisearch_url is None:
        yield None
        return
    async with httpx.AsyncClient(
        base_url=str(settings.meilisearch_url),
        timeout=httpx.Timeout(
            settings.meilisearch_timeout_seconds,
            connect=settings.meilisearch_connect_timeout_seconds,
        ),
        limits=httpx.Limits(max_connections=10, max_keepalive_connections=5),
        follow_redirects=False,
    ) as client:
        yield MeilisearchIndex(client, settings)
