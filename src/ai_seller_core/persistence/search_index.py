from __future__ import annotations

from typing import Protocol


class SearchIndexCleanupError(RuntimeError):
    """The external search index did not confirm a cleanup operation."""


class SearchIndexOperationError(RuntimeError):
    """The external search index rejected or failed an operation."""


class ProjectSearchIndex(Protocol):
    async def delete_project_documents(self, project_id: str) -> None: ...

    async def upsert_knowledge_documents(
        self,
        *,
        project_id: str,
        generation_id: str,
        documents: list[dict[str, object]],
    ) -> None: ...

    async def delete_knowledge_generation(
        self,
        *,
        project_id: str,
        generation_id: str,
    ) -> None: ...

    async def search_knowledge_documents(
        self,
        *,
        project_id: str,
        generation_id: str,
        vector: list[float],
        limit: int,
    ) -> list[tuple[str, float]]: ...
