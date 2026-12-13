from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.persistence.access_policy import Principal, ProjectPermission
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.billing_models import LlmModel
from ai_seller_core.persistence.catalog_models import (
    KnowledgeGeneration,
    ProjectKnowledgeSettings,
)
from ai_seller_core.persistence.dialog_settings_service import (
    DialogSettingsRevisionConflictError,
)
from ai_seller_core.persistence.models import AuditLog, Project


class EmbeddingModelUnavailableError(ValueError):
    def __init__(self, model_id: str) -> None:
        super().__init__(
            f"Embedding model {model_id!r} is not active or lacks embeddings capability"
        )
        self.model_id = model_id


class KnowledgeDocumentsRequiredError(ValueError):
    pass


def _require_transaction(session: AsyncSession) -> None:
    if not session.in_transaction():
        raise RuntimeError("Knowledge settings operations require an active transaction")


async def get_active_knowledge_settings(
    session: AsyncSession,
    *,
    project_id: str,
) -> ProjectKnowledgeSettings | None:
    _require_transaction(session)
    return await session.scalar(
        select(ProjectKnowledgeSettings)
        .where(ProjectKnowledgeSettings.project_id == project_id)
        .order_by(ProjectKnowledgeSettings.revision.desc())
        .limit(1)
    )


async def get_active_knowledge_generation(
    session: AsyncSession,
    *,
    project_id: str,
    generation_id: str | None,
) -> KnowledgeGeneration | None:
    _require_transaction(session)
    if generation_id is None:
        return None
    return await session.scalar(
        select(KnowledgeGeneration).where(
            KnowledgeGeneration.project_id == project_id,
            KnowledgeGeneration.id == generation_id,
        )
    )


async def update_knowledge_settings(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    expected_revision: int,
    embedding_model_id: str | None,
    embedding_model_version: int | None,
) -> ProjectKnowledgeSettings | None:
    _require_transaction(session)
    project = await require_project_access(
        session,
        principal,
        project_id,
        permission=ProjectPermission.MANAGE,
    )
    await session.scalar(
        select(Project.id).where(Project.id == project.id).with_for_update()
    )

    current = await get_active_knowledge_settings(session, project_id=project_id)
    current_revision = current.revision if current is not None else 0
    if current_revision != expected_revision:
        raise DialogSettingsRevisionConflictError(current_revision)

    if embedding_model_id is not None:
        if embedding_model_version is None:
            raise ValueError(
                "embedding_model_version is required when embedding_model_id is provided"
            )
        models = list(
            (
                await session.scalars(
                    select(LlmModel)
                    .where(
                        LlmModel.model_id == embedding_model_id,
                        LlmModel.version == embedding_model_version,
                        LlmModel.is_active.is_(True),
                    )
                    .with_for_update()
                )
            ).all()
        )
        if (
            len(models) != 1
            or models[0].capabilities.get("embeddings") is not True
        ):
            raise EmbeddingModelUnavailableError(embedding_model_id)

    if (
        current is not None
        and current.embedding_model_id == embedding_model_id
        and current.embedding_model_version == embedding_model_version
    ):
        return current
    if current is None and embedding_model_id is None:
        return None

    revision = current_revision + 1
    record = ProjectKnowledgeSettings(
        project_id=project_id,
        revision=revision,
        embedding_model_id=embedding_model_id,
        embedding_model_version=embedding_model_version,
        active_generation_id=(
            current.active_generation_id if current is not None else None
        ),
        created_by=principal.user_id,
    )
    session.add(record)
    session.add(
        AuditLog(
            account_id=project.account_id,
            project_id=project_id,
            actor_id=principal.user_id,
            action="project.knowledge_settings.updated",
            entity_type="project_knowledge_settings",
            entity_id=project_id,
            diff={"revision": str(revision)},
        )
    )
    await session.flush()
    return record
