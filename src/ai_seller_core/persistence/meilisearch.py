"""Private Meilisearch transport. Tenant filters are constructed only here."""

from __future__ import annotations

import asyncio
import hashlib
import json
import math
import re
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta

import httpx

from ai_seller_core.core.config import Settings
from ai_seller_core.persistence.search_index import (
    SearchIndexCleanupError,
    SearchIndexOperationError,
    SearchRequestRejectedError,
    SearchSubmissionAmbiguousError,
    SearchTaskFailedError,
    SearchTaskPendingError,
    SearchTaskReceiptError,
)

FILTERABLE = ["project_id", "generation_id", "object_type"]
MAX_BATCH_BYTES = 8 * 1024 * 1024
SUPPORTED_VERSION = "1.60.1"
MAX_EMBEDDERS = 128
SEARCH_ACTIONS = ["search", "settings.get", "indexes.get"]
INDEX_ACTIONS = [
    "documents.get",
    "documents.add",
    "documents.delete",
    "settings.get",
    "indexes.get",
    "tasks.get",
]


def index_profile(*, products: bool, attributes=()):
    profile = {
        "filterableAttributes": FILTERABLE
        + (
            ["active", "category", "currency", "price", "in_stock"]
            + ["attributes." + name for name in attributes]
            if products
            else ["document_id", "document_version", "fingerprint"]
        ),
        "displayedAttributes": [
            "id",
            "product_id" if products else "chunk_id",
            "project_id",
            "generation_id",
            "object_type",
        ],
        "searchableAttributes": [
            "sku_normalized",
            "external_id",
            "sku",
            "name",
            "category",
            "brand",
            "attributes",
            "description",
        ]
        if products
        else ["content"],
        "sortableAttributes": ["price", "name_sort"] if products else [],
        "pagination": {"maxTotalHits": 1000},
    }
    if not products:
        profile["displayedAttributes"] += ["document_id", "document_version"]
    if products:
        profile["typoTolerance"] = {"disableOnAttributes": ["sku", "sku_normalized", "external_id"]}
    return profile


@dataclass(frozen=True)
class SearchTask:
    uid: int
    status: str
    index_uid: str | None
    error_code: str | None = None


def scoped_document_id(project_id, generation_id, object_id):
    if not isinstance(object_id, str) or not object_id:
        raise ValueError("A source object ID is required")
    return hashlib.sha256(json.dumps([project_id, generation_id, object_id]).encode()).hexdigest()


def embedding_space(model_id: str, model_version: int, dimension: int) -> str:
    if (
        not isinstance(model_id, str)
        or not model_id
        or not isinstance(model_version, int)
        or isinstance(model_version, bool)
        or model_version < 1
    ):
        raise ValueError("Invalid embedding model identity")
    if not isinstance(dimension, int) or isinstance(dimension, bool) or dimension < 1:
        raise ValueError("Invalid embedding dimension")
    identity = json.dumps([model_id, model_version, dimension, "text-v1"])
    return "space_" + hashlib.sha256(identity.encode()).hexdigest()[:32]


def _scope(project_id: str, generation_id: str | None = None, object_type="kb_chunk") -> str:
    if not isinstance(project_id, str) or not project_id.strip():
        raise ValueError("A trusted project scope is required")
    clauses = [f"project_id = {json.dumps(project_id)}"]
    if generation_id is not None:
        if not isinstance(generation_id, str) or not generation_id.strip():
            raise ValueError("A trusted generation scope is required")
        clauses += [
            f"generation_id = {json.dumps(generation_id)}",
            f"object_type = {json.dumps(object_type)}",
        ]
    return " AND ".join(clauses)


def _vector(vector: object) -> list[float]:
    if not isinstance(vector, (list, tuple)) or not vector:
        raise ValueError("A nonempty finite vector is required")
    if any(isinstance(v, bool) or not isinstance(v, (int, float)) for v in vector):
        raise ValueError("Vector must contain numbers")
    try:
        result = [float(v) for v in vector]
    except OverflowError:
        raise ValueError("Vector must be finite") from None
    if not all(math.isfinite(v) for v in result) or not any(result):
        raise ValueError("Vector must be finite and nonzero")
    return result


class MeilisearchIndex:
    def __init__(self, client: httpx.AsyncClient, settings: Settings, *, admin_key=None):
        self.client = client
        self.settings = settings
        self.products = settings.meilisearch_index_products
        self.knowledge = settings.meilisearch_index_kb_chunks
        self._settings_lock = asyncio.Lock()
        self._admin_key = admin_key
        self.metrics = {"requests": 0, "polls": 0, "pending": 0, "failed": 0, "ambiguous": 0}

    async def _request(
        self, method: str, path: str, *, body=None, search=False, params=None, admin=False
    ):
        key = (
            self._admin_key
            if admin
            else (
                self.settings.meilisearch_search_api_key
                if search
                else self.settings.meilisearch_api_key
            )
        )
        if key is None:
            raise SearchIndexOperationError("Search credential is not configured")
        self.metrics["requests"] += 1
        mutation = method in {"PUT", "PATCH", "DELETE"} or (
            method == "POST"
            and not path.endswith(("/search", "/documents/fetch"))
            and path != "multi-search"
        )
        try:
            response = await self.client.request(
                method,
                path,
                json=body,
                params=params,
                headers={"Authorization": f"Bearer {key.get_secret_value()}"},
            )
            if response.status_code >= 500 and mutation:
                self.metrics["ambiguous"] += 1
                raise SearchSubmissionAmbiguousError("Search submission outcome is unknown")
            response.raise_for_status()
            data = response.json()
            if not isinstance(data, dict):
                raise ValueError("Invalid search response shape")
            return data
        except (httpx.TransportError, ValueError):
            if mutation:
                self.metrics["ambiguous"] += 1
                raise SearchSubmissionAmbiguousError(
                    "Search submission outcome is unknown"
                ) from None
            raise SearchIndexOperationError("Search index request failed") from None
        except httpx.HTTPStatusError:
            raise SearchRequestRejectedError(response.status_code) from None

    @staticmethod
    def task_uid(receipt):
        uid = receipt.get("taskUid") if isinstance(receipt, dict) else None
        if not isinstance(uid, int) or isinstance(uid, bool) or uid < 0:
            raise SearchSubmissionAmbiguousError("Invalid search task receipt")
        return uid

    async def poll_task(self, uid, *, index_uid=None, admin=False):
        if not isinstance(uid, int) or isinstance(uid, bool) or uid < 0:
            raise ValueError("Invalid task UID")
        self.metrics["polls"] += 1
        data = await self._request("GET", f"tasks/{uid}", admin=admin)
        if (
            not isinstance(data.get("uid"), int)
            or isinstance(data.get("uid"), bool)
            or data.get("uid") != uid
            or (index_uid is not None and data.get("indexUid") != index_uid)
        ):
            raise SearchTaskReceiptError("Search task identity mismatch")
        status = data.get("status")
        if not isinstance(status, str) or status not in {
            "enqueued",
            "processing",
            "succeeded",
            "failed",
            "canceled",
        }:
            raise SearchTaskReceiptError("Invalid search task state")
        error = data.get("error")
        if error is not None and not isinstance(error, dict):
            raise SearchTaskReceiptError("Invalid search task error")
        code = (error or {}).get("code")
        if not isinstance(code, str) or not re.fullmatch(r"[a-zA-Z0-9_]{1,100}", code):
            code = None
        return SearchTask(uid, status, data.get("indexUid"), code)

    async def wait_task(self, uid, *, index_uid=None, admin=False):
        deadline = (
            asyncio.get_running_loop().time() + self.settings.meilisearch_task_timeout_seconds
        )
        delay = 0.1
        while True:
            remaining = deadline - asyncio.get_running_loop().time()
            if remaining <= 0:
                self.metrics["pending"] += 1
                raise SearchTaskPendingError(uid)
            try:
                async with asyncio.timeout(remaining):
                    result = await self.poll_task(uid, index_uid=index_uid, admin=admin)
            except (TimeoutError, SearchIndexOperationError):
                raise SearchTaskPendingError(uid) from None
            if result.status == "succeeded":
                return result
            if result.status in {"failed", "canceled"}:
                self.metrics["failed"] += 1
                raise SearchTaskFailedError(uid, result.error_code or "search_task_failed")
            await asyncio.sleep(min(delay, max(0, deadline - asyncio.get_running_loop().time())))
            delay = min(2.0, delay * 2)

    async def _wait(self, task, *, admin=False):
        return await self.wait_task(
            self.task_uid(task), index_uid=task.get("indexUid"), admin=admin
        )

    async def provision(self):
        """Explicit administration only. Startup and tenant work never change settings."""
        if self._admin_key is None:
            raise SearchIndexOperationError("An explicit administrative credential is required")
        version = await self._request("GET", "version", admin=True)
        if version.get("pkgVersion") != SUPPORTED_VERSION:
            raise SearchIndexOperationError("Unsupported search engine version")
        for index in (self.products, self.knowledge):
            response = await self.client.get(
                f"indexes/{index}",
                headers={"Authorization": "Bearer " + self._admin_key.get_secret_value()},
            )
            if response.status_code == 404:
                await self._wait(
                    await self._request(
                        "POST", "indexes", body={"uid": index, "primaryKey": "id"}, admin=True
                    ),
                    admin=True,
                )
            elif response.status_code != 200 or response.json().get("primaryKey") != "id":
                raise SearchIndexOperationError("Cannot provision an incompatible search index")
            await self._wait(
                await self._request(
                    "PATCH",
                    f"indexes/{index}/settings",
                    admin=True,
                    body=index_profile(
                        products=index == self.products,
                        attributes=self.settings.meilisearch_filterable_product_attributes,
                    ),
                ),
                admin=True,
            )

    async def check(self):
        for index in (self.products, self.knowledge):
            current = await self._request("GET", f"indexes/{index}/settings", search=True)
            expected = index_profile(
                products=index == self.products,
                attributes=self.settings.meilisearch_filterable_product_attributes,
            )
            for field in (
                "filterableAttributes",
                "displayedAttributes",
                "searchableAttributes",
                "sortableAttributes",
            ):
                actual = current.get(field)
                valid = (
                    actual == expected[field]
                    if field == "searchableAttributes"
                    else (
                        isinstance(actual, list)
                        and all(isinstance(a, str) for a in actual)
                        and set(actual) == set(expected[field])
                    )
                )
                if not valid:
                    raise SearchIndexOperationError("Search index profile is not configured")
            if current.get("pagination", {}).get("maxTotalHits") != 1000:
                raise SearchIndexOperationError("Search result window is not configured")
            if index == self.products and set(
                current.get("typoTolerance", {}).get("disableOnAttributes", [])
            ) != set(expected["typoTolerance"]["disableOnAttributes"]):
                raise SearchIndexOperationError("Product identifier typo policy is not configured")

    async def provision_space(self, *, index, model_id, model_version, dimension):
        if self._admin_key is None or index not in (self.products, self.knowledge):
            raise SearchIndexOperationError("Embedding registration requires administration")
        space = embedding_space(model_id, model_version, dimension)
        async with self._settings_lock:
            current = await self._request("GET", f"indexes/{index}/settings/embedders", admin=True)
            expected = {"source": "userProvided", "dimensions": dimension}
            if space in current:
                if any(current[space].get(k) != v for k, v in expected.items()):
                    raise SearchIndexOperationError("Embedding space configuration conflicts")
                return space
            if len(current) >= MAX_EMBEDDERS:
                raise SearchIndexOperationError("Embedding space capacity reached")
            offset = 0
            while True:
                page = await self._request(
                    "GET",
                    f"indexes/{index}/documents",
                    params={"fields": "id", "offset": offset, "limit": 1000},
                    admin=True,
                )
                records = page.get("results")
                if not isinstance(records, list) or any(
                    not isinstance(r, dict) or not isinstance(r.get("id"), str) for r in records
                ):
                    raise SearchIndexOperationError("Invalid index document listing")
                if not records:
                    break
                await self._wait(
                    await self._request(
                        "PUT",
                        f"indexes/{index}/documents",
                        admin=True,
                        body=[{"id": r["id"], "_vectors": {space: None}} for r in records],
                    ),
                    admin=True,
                )
                offset += len(records)
            await self._wait(
                await self._request(
                    "PATCH",
                    f"indexes/{index}/settings/embedders",
                    body={space: expected},
                    admin=True,
                ),
                admin=True,
            )
        return space

    async def require_embedding_space(self, *, model_id, model_version, index=None):
        index = index or self.knowledge
        if index not in (self.products, self.knowledge):
            raise ValueError("Unknown search index")
        spaces = await self._request("GET", f"indexes/{index}/settings/embedders")
        matching = []
        for name, config in spaces.items():
            dim = config.get("dimensions")
            if (
                config.get("source") == "userProvided"
                and isinstance(dim, int)
                and not isinstance(dim, bool)
                and dim > 0
                and embedding_space(model_id, model_version, dim) == name
            ):
                matching.append(dim)
        if len(matching) != 1:
            raise SearchIndexOperationError("Embedding space must be provisioned by administration")
        return matching[0]

    async def _ensure_space(self, space, dimension):
        current = await self._request("GET", f"indexes/{self.knowledge}/settings/embedders")
        config = current.get(space)
        if (
            not isinstance(config, dict)
            or config.get("source") != "userProvided"
            or config.get("dimensions") != dimension
        ):
            raise SearchIndexOperationError("Embedding space must be provisioned by administration")
        return set(current)

    async def upsert_knowledge_documents(
        self,
        *,
        project_id: str,
        generation_id: str,
        model_id: str,
        model_version: int,
        documents: list[dict[str, object]],
        session_factory=None,
        operation_id=None,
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
            identifier = scoped_document_id(project_id, generation_id, chunk_id)
            output.append(
                {
                    "id": identifier,
                    "chunk_id": chunk_id,
                    "project_id": project_id,
                    "generation_id": generation_id,
                    "object_type": "kb_chunk",
                    "_vectors": {space: vector},
                }
            )
            if "document_id" in payload:
                source_id = payload["document_id"]
                if not isinstance(source_id, str) or not 1 <= len(source_id) <= 36:
                    raise ValueError("Invalid knowledge document identity")
                output[-1]["document_id"] = source_id
            content = payload.get("content")
            if content is not None:
                from ai_seller_core.persistence.safe_json import redact_sensitive_data

                version = payload.get("document_version")
                if (
                    not isinstance(content, str)
                    or not content.strip()
                    or "document_id" not in output[-1]
                    or type(version) is not int
                    or version < 1
                ):
                    raise ValueError("Invalid knowledge text projection")
                content = redact_sensitive_data(content, mask_personal_data=True)
                output[-1].update(content=content, document_version=version)
                fingerprint = hashlib.sha256(content.encode()).hexdigest()
            else:
                # Legacy vector-only callers keep a unique identity until explicitly reindexed.
                fingerprint = identifier
            output[-1]["fingerprint"] = fingerprint
            if "projection_hash" in payload:
                projection_hash = payload["projection_hash"]
                if (
                    not isinstance(projection_hash, str)
                    or len(projection_hash) != 64
                    or any(char not in "0123456789abcdef" for char in projection_hash)
                ):
                    raise ValueError("Invalid knowledge projection hash")
                output[-1]["projection_hash"] = projection_hash
        if len(json.dumps(output).encode()) > MAX_BATCH_BYTES:
            raise ValueError("Serialized knowledge batch exceeds 8 MiB")
        spaces = await self._ensure_space(space, dimension)
        for document in output:
            selected = document["_vectors"][space]
            document["_vectors"] = {name: None for name in spaces}
            document["_vectors"][space] = selected
        if len(json.dumps(output).encode()) > MAX_BATCH_BYTES:
            raise ValueError("Serialized vector slots exceed knowledge batch limit")
        if session_factory is not None:
            await self._tracked_knowledge_upsert(
                session_factory, project_id, generation_id, operation_id, output
            )
            return
        await self._wait(
            await self._request(
                "POST",
                f"indexes/{self.knowledge}/documents",
                body=output,
            )
        )

    async def search_knowledge_documents(
        self,
        *,
        project_id: str,
        generation_id: str,
        vector: list[float] | None = None,
        model_id: str,
        model_version: int,
        limit: int,
        query: str | None = None,
        search_type: str = "vector",
        relevance_threshold: float = 0.0,
        semantic_ratio: float = 0.5,
        document_ids: list[str] | None = None,
        deduplicate: bool = True,
    ) -> list[tuple[str, float]]:
        scope = _scope(project_id, generation_id)
        if type(limit) is not int or not 1 <= limit <= 5:
            raise ValueError("Knowledge search limit must be between 1 and 5")
        if search_type not in {"keyword", "vector", "hybrid"}:
            raise ValueError("Invalid knowledge search type")
        for name, value in (("threshold", relevance_threshold), ("ratio", semantic_ratio)):
            if isinstance(value, bool) or not isinstance(value, (int, float)):
                raise ValueError("Invalid knowledge search " + name)
            if not math.isfinite(value) or not 0 <= value <= 1:
                raise ValueError("Invalid knowledge search " + name)
        if type(deduplicate) is not bool:
            raise ValueError("Invalid knowledge distinct policy")
        if document_ids is not None:
            if not isinstance(document_ids, list) or len(document_ids) > 100:
                raise ValueError("Invalid knowledge document scope")
            if any(
                not isinstance(value, str) or not 1 <= len(value) <= 36 for value in document_ids
            ):
                raise ValueError("Invalid knowledge document scope")
            if not document_ids:
                return []
            scope += " AND document_id IN [" + ",".join(json.dumps(v) for v in document_ids) + "]"
        body = {
            "filter": scope,
            "limit": limit,
            "showRankingScore": True,
            "rankingScoreThreshold": relevance_threshold,
            "attributesToRetrieve": [
                "chunk_id",
                "project_id",
                "generation_id",
                "object_type",
                "document_id",
                "document_version",
            ],
        }
        if deduplicate:
            body["distinct"] = "fingerprint"
        if search_type in {"keyword", "hybrid"}:
            if not isinstance(query, str) or not query.strip() or len(query) > 4000:
                raise ValueError("Knowledge text query is required")
            body["q"] = query.strip()
        if search_type != "keyword":
            selected_vector = _vector(vector)
            body["vector"] = selected_vector
            body["hybrid"] = {
                "embedder": embedding_space(model_id, model_version, len(selected_vector)),
                "semanticRatio": 1.0 if search_type == "vector" else semantic_ratio,
            }
        result = await self._request(
            "POST",
            f"indexes/{self.knowledge}/search",
            search=True,
            body=body,
        )
        try:
            hits = result["hits"]
            if not isinstance(hits, list) or len(hits) > limit:
                raise ValueError
            output, seen = [], set()
            for hit in hits:
                if (
                    hit["project_id"] != project_id
                    or hit["generation_id"] != generation_id
                    or hit["object_type"] != "kb_chunk"
                    or (document_ids is not None and hit.get("document_id") not in document_ids)
                ):
                    raise ValueError
                raw_score = hit["_rankingScore"]
                if isinstance(raw_score, bool) or not isinstance(raw_score, (int, float)):
                    raise ValueError
                score = float(raw_score)
                if not math.isfinite(score) or not 0 <= score <= 1:
                    raise ValueError
                chunk_id = hit["chunk_id"]
                if not isinstance(chunk_id, str) or not chunk_id or chunk_id in seen:
                    raise ValueError
                seen.add(chunk_id)
                output.append((chunk_id, score))
            return output
        except (KeyError, ValueError, TypeError):
            raise SearchIndexOperationError(
                "Search returned invalid or out-of-scope results"
            ) from None

    async def _delete(self, index: str, scope: str):
        try:
            await self._wait(
                await self._request(
                    "POST",
                    f"indexes/{index}/documents/delete",
                    body={"filter": scope},
                )
            )
            result = await self._request(
                "POST",
                f"indexes/{index}/documents/fetch",
                body={"filter": scope, "fields": ["id"], "limit": 1},
            )
            if result.get("results") != []:
                raise SearchIndexOperationError("Search cleanup verification failed")
        except SearchIndexOperationError as error:
            raise SearchIndexCleanupError("Search index cleanup was not confirmed") from error

    async def delete_knowledge_document_versions(
        self, *, project_id, document_ids, legacy_ids, legacy_limits
    ):
        """Erase a logical source, including legacy projections without source metadata."""
        import asyncio
        from uuid import NAMESPACE_URL, uuid5

        async def points():
            offset = 0
            while True:
                result = await self._request(
                    "POST",
                    f"indexes/{self.knowledge}/documents/fetch",
                    body={
                        "filter": _scope(project_id, None, "kb_chunk"),
                        "offset": offset,
                        "limit": 500,
                        "fields": [
                            "id",
                            "chunk_id",
                            "generation_id",
                            "project_id",
                            "object_type",
                            "document_id",
                        ],
                    },
                )
                rows = result.get("results")
                if not isinstance(rows, list):
                    raise SearchIndexCleanupError("Knowledge erasure verification is unavailable")
                for row in rows:
                    if (
                        row.get("project_id") != project_id
                        or row.get("object_type") != "kb_chunk"
                        or not all(
                            isinstance(row.get(key), str) and row[key]
                            for key in ("id", "chunk_id", "generation_id")
                        )
                    ):
                        raise SearchIndexCleanupError("Knowledge erasure scope is unconfirmed")
                    yield row
                if len(rows) < 500:
                    return
                offset += len(rows)

        targets, legacy = set(), {}
        async for point in points():
            if point.get("document_id") in document_ids:
                targets.add(point["id"])
            elif point.get("document_id") is None:
                if point["generation_id"] + ":" + point["chunk_id"] in legacy_ids:
                    targets.add(point["id"])
                else:
                    legacy.setdefault(point["generation_id"], {}).setdefault(
                        point["chunk_id"], []
                    ).append(point["id"])
        for generation_id, pending in legacy.items():
            bound = legacy_limits.get(generation_id, 0)
            if type(bound) is not int or bound < 0:
                raise SearchIndexCleanupError("Invalid legacy knowledge erasure bound")
            # Old failed generations may have lost their SQL chunks before a write task finished.
            # Original deterministic chunk IDs remain recoverable from the frozen count.
            for document_id in sorted(document_ids):
                for index in range(bound):
                    chunk_id = str(
                        uuid5(
                            NAMESPACE_URL,
                            f"knowledge:{project_id}:{generation_id}:{document_id}:{index}",
                        )
                    )
                    targets.update(pending.pop(chunk_id, ()))
                    if index % 512 == 0:
                        await asyncio.sleep(0)
                if not pending:
                    break
        ordered = sorted(targets)
        try:
            for start in range(0, len(ordered), 500):
                await self._wait(
                    await self._request(
                        "POST",
                        f"indexes/{self.knowledge}/documents/delete-batch",
                        body=ordered[start : start + 500],
                    )
                )
            async for point in points():
                if point["id"] in targets or point.get("document_id") in document_ids:
                    raise SearchIndexCleanupError("Knowledge erasure was not confirmed")
        except SearchIndexOperationError as error:
            raise SearchIndexCleanupError("Knowledge erasure was not confirmed") from error

    async def delete_knowledge_generation(self, *, project_id: str, generation_id: str):
        await self._delete(self.knowledge, _scope(project_id, generation_id))

    async def delete_project_documents(self, project_id: str):
        scope = _scope(project_id)
        for index in (self.products, self.knowledge):
            await self._delete(index, scope)

    async def submit_catalog_operation(self, session_factory, *, project_id, operation_id):
        from ai_seller_core.persistence.search_lifecycle import project_search_guard

        async with project_search_guard(session_factory, project_id):
            return await self._submit_catalog_operation(
                session_factory, project_id=project_id, operation_id=operation_id
            )

    async def _submit_catalog_operation(self, session_factory, *, project_id, operation_id):
        """Persist submitting before I/O, then the receipt; never resend an ambiguous write.

        Projection, revision/generation orchestration and reconciliation belong to step 7.
        This method transports an already prepared, scoped operation only.
        """
        from sqlalchemy import select

        from ai_seller_core.persistence.catalog_pipeline_models import CatalogIndexOperation
        from ai_seller_core.persistence.models import Project

        async with session_factory() as session, session.begin():
            operation = await session.scalar(
                select(CatalogIndexOperation)
                .where(
                    CatalogIndexOperation.project_id == project_id,
                    CatalogIndexOperation.id == operation_id,
                )
                .with_for_update()
            )
            if operation is None:
                raise SearchIndexOperationError("Search operation not found")
            if operation.task_uid is not None:
                return operation.task_uid
            if operation.status == "submitting":
                operation.status = "ambiguous"
                operation.error_code = "submission_receipt_missing"
                return None
            if operation.status != "pending":
                return None
            project = await session.get(Project, project_id)
            if project is None or project.status != "active":
                raise SearchIndexOperationError("Search project is not active")
            index = operation.index_name
            if index != self.products:
                raise SearchIndexOperationError("Search operation index is not allowed")
            generation = operation.generation_id
            kind = "product" if index == self.products else "kb_chunk"
            if operation.kind == "upsert":
                body = operation.payload.get("documents")
                if not isinstance(body, list) or not 1 <= len(body) <= 1000:
                    raise ValueError("Invalid prepared document batch")
                for doc in body:
                    if (
                        not isinstance(doc, dict)
                        or doc.get("project_id") != project_id
                        or doc.get("generation_id") != generation
                        or doc.get("object_type") != kind
                        or not isinstance(doc.get("id"), str)
                        or not doc["id"]
                    ):
                        raise ValueError("Prepared document is outside the operation scope")
                    if doc["id"] != scoped_document_id(
                        project_id, generation, doc.get("product_id")
                    ):
                        raise ValueError("Prepared document ID is outside the operation scope")
                method, path = "POST", f"indexes/{index}/documents"
            elif operation.kind in {"delete", "cleanup"}:
                body = {"filter": _scope(project_id, generation, kind)}
                method, path = "POST", f"indexes/{index}/documents/delete"
            else:
                raise ValueError("Unknown search operation kind")
            canonical = json.dumps(
                body, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
            ).encode()
            if len(canonical) > MAX_BATCH_BYTES:
                raise ValueError("Prepared search request exceeds 8 MiB")
            if hashlib.sha256(canonical).hexdigest() != operation.request_hash:
                raise ValueError("Prepared search request hash differs")
            operation.status = "submitting"
            operation.attempts += 1
            attempt = operation.attempts
            prepared_hash = operation.request_hash
        uid = None
        error = None
        try:
            uid = self.task_uid(await self._request(method, path, body=body))
        except SearchSubmissionAmbiguousError:
            error = "submission_unconfirmed"
        except SearchRequestRejectedError:
            error = "submission_rejected"
        except SearchIndexOperationError:
            error = "submission_unconfirmed"
        async with session_factory() as session, session.begin():
            operation = await session.scalar(
                select(CatalogIndexOperation)
                .where(
                    CatalogIndexOperation.project_id == project_id,
                    CatalogIndexOperation.id == operation_id,
                )
                .with_for_update()
            )
            if (
                operation is None
                or operation.attempts != attempt
                or operation.request_hash != prepared_hash
            ):
                raise SearchIndexOperationError("Search receipt fence changed")
            if uid is not None:
                if operation.task_uid is not None and operation.task_uid != uid:
                    raise SearchIndexOperationError("Conflicting search receipt")
                operation.task_uid = uid
            # A second caller may have observed submitting while this request was
            # still in flight. Its conservative ambiguous marker must not lose a
            # subsequently received, valid receipt for the same immutable attempt.
            if operation.status == "submitting" or (
                operation.status == "ambiguous"
                and operation.error_code == "submission_receipt_missing"
            ):
                operation.error_code = error
                operation.status = (
                    "enqueued"
                    if uid is not None
                    else ("failed" if error == "submission_rejected" else "ambiguous")
                )
            if operation.status == "failed":
                operation.completed_at = datetime.now(UTC)
        return uid

    async def catalog_vector_spaces(self):
        spaces = await self._request("GET", f"indexes/{self.products}/settings/embedders")
        return {name for name, config in spaces.items() if config.get("source") == "userProvided"}

    async def search_catalog_documents(self, *, project_id, generation_id, query, filters,
                                       vector=None, mode="keyword", model_id=None,
                                       model_version=None, limit=10, offset=0):
        if mode not in {"keyword", "semantic", "hybrid"} or not 1 <= limit <= 100:
            raise ValueError("Invalid catalog search mode or limit")
        if not 0 <= offset < 1000 or offset + limit > 1000:
            raise ValueError("Catalog ranked window is limited to 1000 candidates")
        clauses = [_scope(project_id, generation_id, "product"), "active = true"]
        for key in ("category", "currency", "in_stock"):
            if filters.get(key) is not None:
                clauses.append(f"{key} = {json.dumps(filters[key], ensure_ascii=False)}")
        # Float projection only narrows candidates; exact Decimal bounds are rechecked in SQL.
        for key, operator, direction in (("price_min", ">=", -math.inf),
                                         ("price_max", "<=", math.inf)):
            if filters.get(key) is not None:
                value = math.nextafter(float(filters[key]), direction)
                clauses.append(f"price {operator} {json.dumps(value)}")
        for key, value in filters.get("attributes", {}).items():
            if key not in self.settings.meilisearch_filterable_product_attributes:
                raise ValueError("Product attribute filter is not allowed")
            clauses.append(f"attributes.{key} = {json.dumps(value, ensure_ascii=False)}")
        body = {"q": query, "filter": " AND ".join(clauses), "limit": limit, "offset": offset,
                "showRankingScore": True,
                "attributesToRetrieve": [
                    "id", "product_id", "project_id", "generation_id", "object_type"]}
        if mode != "keyword":
            vector = _vector(vector)
            body["vector"] = vector
            body["hybrid"] = {"embedder": embedding_space(model_id, model_version, len(vector)),
                              "semanticRatio": 1 if mode == "semantic" else 0.5}
        result = await self._request(
            "POST", f"indexes/{self.products}/search", search=True, body=body)
        try:
            hits = result["hits"]
            if not isinstance(hits, list) or len(hits) > limit:
                raise ValueError
            output = []
            for hit in hits:
                if (hit["project_id"] != project_id or hit["generation_id"] != generation_id
                    or hit["object_type"] != "product"
                    or hit["id"] != scoped_document_id(
                        project_id, generation_id, hit["product_id"])):
                    raise ValueError
                score = float(hit["_rankingScore"])
                if not math.isfinite(score) or not 0 <= score <= 1:
                    raise ValueError
                output.append((hit["product_id"], score))
            return output
        except (KeyError, TypeError, ValueError, OverflowError):
            raise SearchIndexOperationError("Invalid scoped catalog search response") from None

    async def catalog_fingerprint(self, *, project_id, generation_id):
        """Exhaustive documents API, independent of the ranked search window."""
        count, checksum, offset = 0, 0, 0
        while True:
            data = await self._request(
                "POST", f"indexes/{self.products}/documents/fetch",
                body={"filter": _scope(project_id, generation_id, "product"),
                      "fields": ["id", "projection_hash"], "offset": offset, "limit": 500},
            )
            documents = data.get("results")
            if not isinstance(documents, list):
                raise SearchIndexOperationError("Invalid catalog verification response")
            for doc in documents:
                if not isinstance(doc.get("id"), str) or not isinstance(
                    doc.get("projection_hash"), str,
                ):
                    raise SearchIndexOperationError("Incomplete catalog verification response")
                encoded = json.dumps(
                    [doc["id"], doc["projection_hash"]], sort_keys=True,
                    separators=(",", ":"), ensure_ascii=False,
                ).encode()
                checksum ^= int(hashlib.sha256(encoded).hexdigest(), 16)
                count += 1
            offset += len(documents)
            if len(documents) < 500:
                return count, checksum

    async def poll_catalog_operation(self, session_factory, *, project_id, operation_id):
        """One short request and a separate commit. No SQL transaction is held over HTTP."""
        from sqlalchemy import select

        from ai_seller_core.persistence.catalog_pipeline_models import CatalogIndexOperation

        async with session_factory() as session:
            operation = await session.scalar(
                select(CatalogIndexOperation).where(
                    CatalogIndexOperation.project_id == project_id,
                    CatalogIndexOperation.id == operation_id,
                )
            )
            if operation is None:
                raise SearchIndexOperationError("Search operation not found")
            if (
                operation.status in {"succeeded", "failed", "ambiguous"}
                or operation.task_uid is None
            ):
                return operation.status
            uid, index = operation.task_uid, operation.index_name
            if index != self.products:
                raise SearchIndexOperationError("Search operation index is not allowed")
        ambiguous = None
        try:
            task = await self.poll_task(uid, index_uid=index)
        except SearchTaskReceiptError:
            task = None
            ambiguous = "task_receipt_invalid"
        except SearchRequestRejectedError as error:
            task = None
            if error.status_code == 404:
                ambiguous = "task_receipt_missing"
        except SearchIndexOperationError:
            task = None
        async with session_factory() as session, session.begin():
            operation = await session.scalar(
                select(CatalogIndexOperation)
                .where(
                    CatalogIndexOperation.project_id == project_id,
                    CatalogIndexOperation.id == operation_id,
                )
                .with_for_update()
            )
            if operation is None or operation.task_uid != uid:
                raise SearchIndexOperationError("Search task receipt fence changed")
            if operation.status in {"succeeded", "failed", "ambiguous"}:
                return operation.status
            delay = max(
                0.2, min(30.0, (operation.available_at - operation.updated_at).total_seconds() * 2)
            )
            if ambiguous:
                operation.status = "ambiguous"
                operation.error_code = ambiguous
                return "ambiguous"
            if task is None:
                operation.error_code = "task_confirmation_pending"
                operation.available_at = datetime.now(UTC) + timedelta(seconds=delay)
                return "pending_confirmation"
            operation.status = "failed" if task.status in {"failed", "canceled"} else task.status
            operation.error_code = (
                (task.error_code or "search_task_failed") if operation.status == "failed" else None
            )
            if operation.status in {"succeeded", "failed"}:
                operation.completed_at = datetime.now(UTC)
            else:
                operation.available_at = datetime.now(UTC) + timedelta(seconds=delay)
            return operation.status

    async def _tracked_knowledge_upsert(self, factory, project_id, generation_id, key, documents):
        from sqlalchemy import select

        from ai_seller_core.persistence.catalog_pipeline_models import KnowledgeIndexOperation
        from ai_seller_core.persistence.search_lifecycle import project_search_guard

        digest = hashlib.sha256(
            json.dumps(
                documents,
                sort_keys=True,
                separators=(",", ":"),
                ensure_ascii=False,
                allow_nan=False,
            ).encode()
        ).hexdigest()
        if not isinstance(key, str) or not 1 <= len(key) <= 200:
            raise ValueError("A durable knowledge write identity is required")
        async with project_search_guard(factory, project_id):
            async with factory() as session, session.begin():
                from ai_seller_core.persistence.knowledge_service import (
                    require_visible_knowledge_write,
                )

                await require_visible_knowledge_write(session, project_id, generation_id, documents)
                operation = await session.scalar(
                    select(KnowledgeIndexOperation)
                    .where(
                        KnowledgeIndexOperation.project_id == project_id,
                        KnowledgeIndexOperation.operation_key == key,
                    )
                    .with_for_update()
                )
                if operation is None:
                    operation = KnowledgeIndexOperation(
                        project_id=project_id,
                        generation_id=generation_id,
                        operation_key=key,
                        index_name=self.knowledge,
                        request_hash=digest,
                        status="submitting",
                    )
                    session.add(operation)
                    await session.flush()
                    fresh = True
                else:
                    fresh = False
                    compatible_digests = {digest}
                    for excluded in (
                        {"fingerprint", "content", "document_version"},
                        {"fingerprint", "content", "document_version", "document_id"},
                    ):
                        compatible_digests.add(
                            hashlib.sha256(
                                json.dumps(
                                    [
                                        {k: v for k, v in document.items() if k not in excluded}
                                        for document in documents
                                    ],
                                    sort_keys=True,
                                    separators=(",", ":"),
                                    ensure_ascii=False,
                                    allow_nan=False,
                                ).encode()
                            ).hexdigest()
                        )
                    if (
                        operation.request_hash not in compatible_digests
                        or operation.generation_id != generation_id
                    ):
                        raise SearchIndexOperationError("Knowledge search receipt identity changed")
                uid, operation_id = operation.task_uid, operation.id
                if not fresh and uid is None:
                    raise SearchIndexOperationError(
                        "Knowledge search submission requires reconciliation"
                    )
            if fresh:
                try:
                    uid = self.task_uid(
                        await self._request(
                            "POST", f"indexes/{self.knowledge}/documents", body=documents
                        )
                    )
                except BaseException as error:
                    async with factory() as session, session.begin():
                        operation = await session.get(KnowledgeIndexOperation, operation_id)
                        operation.status = (
                            "failed"
                            if isinstance(error, SearchRequestRejectedError)
                            else "ambiguous"
                        )
                    raise
                async with factory() as session, session.begin():
                    operation = await session.get(KnowledgeIndexOperation, operation_id)
                    operation.task_uid, operation.status = uid, "enqueued"
            await self.wait_task(uid, index_uid=self.knowledge)
            async with factory() as session, session.begin():
                operation = await session.get(KnowledgeIndexOperation, operation_id)
                operation.status = "succeeded"

    async def confirm_project_writes(self, factory, project_id, *, knowledge_only=False):
        """Called under the exclusive purge barrier; never cancel another tenant's tasks."""
        from sqlalchemy import select

        from ai_seller_core.persistence.catalog_pipeline_models import (
            CatalogIndexOperation,
            KnowledgeIndexOperation,
        )

        async with factory() as session:
            operations = list(
                (
                    await session.scalars(
                        select(CatalogIndexOperation).where(
                            CatalogIndexOperation.project_id == project_id,
                            not knowledge_only,
                            CatalogIndexOperation.status.not_in(["pending", "succeeded"]),
                        )
                    )
                ).all()
            )
            operations += list(
                (
                    await session.scalars(
                        select(KnowledgeIndexOperation).where(
                            KnowledgeIndexOperation.project_id == project_id,
                            KnowledgeIndexOperation.status != "succeeded",
                        )
                    )
                ).all()
            )
        for operation in operations:
            if operation.task_uid is None:
                if operation.status == "failed":
                    continue
                raise SearchIndexCleanupError("A search submission has no confirmed receipt")
            if operation.index_name not in (self.products, self.knowledge):
                raise SearchIndexCleanupError("A search receipt references an unconfigured index")
            try:
                task = await self.poll_task(operation.task_uid, index_uid=operation.index_name)
                if task.status not in {"succeeded", "failed", "canceled"}:
                    raise SearchIndexCleanupError("A project search write is still pending")
            except SearchIndexOperationError as error:
                raise SearchIndexCleanupError("A project search receipt is unconfirmed") from error

    async def knowledge_fingerprint(self, *, project_id, generation_id):
        """Verify every KB projection, independent of the ranked search window."""
        count, checksum, offset = 0, 0, 0
        while True:
            data = await self._request(
                "POST",
                f"indexes/{self.knowledge}/documents/fetch",
                body={
                    "filter": _scope(project_id, generation_id, "kb_chunk"),
                    "fields": ["chunk_id", "projection_hash"],
                    "offset": offset,
                    "limit": 500,
                },
            )
            documents = data.get("results")
            if not isinstance(documents, list):
                raise SearchIndexOperationError("Invalid knowledge verification response")
            for document in documents:
                if not isinstance(document.get("chunk_id"), str) or not isinstance(
                    document.get("projection_hash"), str
                ):
                    raise SearchIndexOperationError("Incomplete knowledge verification response")
                encoded = json.dumps(
                    [document["chunk_id"], document["projection_hash"]],
                    sort_keys=True,
                    separators=(",", ":"),
                    ensure_ascii=False,
                ).encode()
                checksum ^= int(hashlib.sha256(encoded).hexdigest(), 16)
                count += 1
            offset += len(documents)
            if len(documents) < 500:
                return count, checksum

    async def scoped_document_count(self, *, project_id, generation_id, knowledge=False):
        index = self.knowledge if knowledge else self.products
        data = await self._request(
            "POST",
            f"indexes/{index}/documents/fetch",
            body={
                "filter": _scope(project_id, generation_id, "kb_chunk" if knowledge else "product"),
                "fields": ["id"],
                "limit": 0,
            },
        )
        total = data.get("total")
        if type(total) is not int or total < 0 or data.get("results") != []:
            raise SearchIndexOperationError("Invalid scoped document count")
        return total


@asynccontextmanager
async def search_index_lifespan(settings: Settings, *, admin_key=None):
    if settings.meilisearch_url is None:
        yield None
        return
    async with httpx.AsyncClient(
        base_url=str(settings.meilisearch_url),
        timeout=httpx.Timeout(
            settings.meilisearch_timeout_seconds,
            connect=settings.meilisearch_connect_timeout_seconds,
        ),
        limits=httpx.Limits(
            max_connections=settings.meilisearch_max_connections,
            max_keepalive_connections=settings.meilisearch_max_keepalive_connections,
        ),
        follow_redirects=False,
    ) as client:
        yield MeilisearchIndex(client, settings, admin_key=admin_key)
