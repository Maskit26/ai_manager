from __future__ import annotations

from typing import Protocol


class SearchIndexCleanupError(RuntimeError):
    """The external search index did not confirm a cleanup operation."""


class SearchIndexOperationError(RuntimeError):
    """The external search index rejected or failed an operation."""


class ProjectSearchCleanup(Protocol):
    async def delete_project_documents(self, project_id: str) -> None: ...


class ConfirmedProjectCleanup:
    """SQL purge can proceed only for externally confirmed projects."""

    def __init__(self, project_ids: set[str]):
        self.project_ids = frozenset(project_ids)

    async def delete_project_documents(self, project_id: str) -> None:
        if project_id not in self.project_ids:
            raise SearchIndexCleanupError("External project cleanup has not been confirmed")


class ProjectSearchIndex(ProjectSearchCleanup, Protocol):

    async def upsert_knowledge_documents(
        self,
        *,
        project_id: str,
        generation_id: str,
        model_id: str,
        model_version: int,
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
        model_id: str,
        model_version: int,
        limit: int,
    ) -> list[tuple[str, float]]: ...
