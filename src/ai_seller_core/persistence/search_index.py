from __future__ import annotations

from typing import Protocol


class SearchIndexCleanupError(RuntimeError):
    """The external search index did not confirm a cleanup operation."""


class SearchIndexOperationError(RuntimeError):
    """The external search index rejected or failed an operation."""


class SearchTaskPendingError(SearchIndexOperationError):
    """The task is accepted; keep its UID and resume polling instead of resubmission."""

    def __init__(self, task_uid: int):
        self.task_uid = task_uid
        super().__init__(f"Search task {task_uid} confirmation is pending")


class SearchSubmissionAmbiguousError(SearchIndexOperationError):
    """A write may have reached the engine but no usable receipt was received."""


class SearchRequestRejectedError(SearchIndexOperationError):
    def __init__(self, status_code: int):
        self.status_code = status_code
        super().__init__(f"Search request rejected ({status_code})")


class SearchTaskReceiptError(SearchIndexOperationError):
    """A known task returned an incompatible identity or response schema."""


class SearchTaskFailedError(SearchIndexOperationError):
    def __init__(self, task_uid: int, code: str = "search_task_failed"):
        self.task_uid = task_uid
        self.code = code
        super().__init__(f"Search task {task_uid} did not succeed")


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
    async def delete_knowledge_document_versions(
        self,
        *,
        project_id: str,
        document_ids: set[str],
        legacy_ids: set[str],
        legacy_limits: dict[str, int],
    ) -> None: ...
    async def knowledge_fingerprint(
        self, *, project_id: str, generation_id: str
    ) -> tuple[int, int]: ...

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
    ) -> list[tuple[str, float]]: ...
