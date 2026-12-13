from __future__ import annotations

import re
from datetime import datetime
from uuid import UUID

from fastapi import APIRouter, Header, HTTPException, Response
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.api.dependencies import (
    DatabaseSession,
    IdempotencyKey,
    ProjectManager,
    ProjectReader,
)
from ai_seller_core.persistence.access_policy import Principal, ProjectPermission
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.catalog_models import (
    KnowledgeGeneration,
    ProjectKnowledgeSettings,
)
from ai_seller_core.persistence.dialog_settings_service import (
    DialogSettingsPreconditionError,
)
from ai_seller_core.persistence.idempotency_service import execute_idempotently
from ai_seller_core.persistence.knowledge_settings_service import (
    EmbeddingModelUnavailableError,
    get_active_knowledge_generation,
    get_active_knowledge_settings,
    update_knowledge_settings,
)

router = APIRouter(tags=["projects"])


class KnowledgeSettingsUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    embedding_model_id: str | None = Field(max_length=255)


class KnowledgeGenerationRead(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    model_id: str
    model_version: int = Field(ge=1)
    dimension: int = Field(gt=0)
    status: str


class KnowledgeSettingsRead(BaseModel):
    model_config = ConfigDict(extra="forbid")

    project_id: UUID
    revision: int = Field(ge=0)
    embedding_model_id: str | None
    active_generation_id: UUID | None
    active_generation: KnowledgeGenerationRead | None
    updated_at: datetime | None


def _read_model(
    project_id: str,
    record: ProjectKnowledgeSettings | None,
    generation: KnowledgeGeneration | None,
) -> KnowledgeSettingsRead:
    return KnowledgeSettingsRead(
        project_id=project_id,
        revision=record.revision if record is not None else 0,
        embedding_model_id=(
            record.embedding_model_id if record is not None else None
        ),
        active_generation_id=(
            record.active_generation_id if record is not None else None
        ),
        active_generation=(
            KnowledgeGenerationRead(
                id=generation.id,
                model_id=generation.model_id,
                model_version=generation.model_version,
                dimension=generation.dimension,
                status=generation.status,
            )
            if generation is not None
            else None
        ),
        updated_at=record.created_at if record is not None else None,
    )


def _response_data(
    project_id: str,
    record: ProjectKnowledgeSettings | None,
    generation: KnowledgeGeneration | None,
) -> dict[str, object]:
    return _read_model(project_id, record, generation).model_dump(mode="json")


def _parse_if_match(value: str | None) -> int:
    if value is None:
        raise DialogSettingsPreconditionError("If-Match header is required")
    match = re.fullmatch(r'"(0|[1-9][0-9]*)"', value.strip())
    if match is None:
        raise DialogSettingsPreconditionError(
            'If-Match must be a quoted revision, for example "0"'
        )
    return int(match.group(1))


@router.get(
    "/projects/{project_id}/knowledge/settings",
    response_model=KnowledgeSettingsRead,
    summary="Получить настройки базы знаний проекта",
    description=(
        "Возвращает выбранную embedding-модель, активное поколение индекса "
        "и revision. Для проекта без сохранённых настроек возвращает пустые "
        "model/generation с revision 0."
    ),
)
async def get_knowledge_settings(
    project_id: UUID,
    response: Response,
    principal: ProjectReader,
    session: DatabaseSession,
) -> KnowledgeSettingsRead:
    async with session.begin():
        await require_project_access(
            session,
            principal,
            str(project_id),
            permission=ProjectPermission.READ,
        )
        record = await get_active_knowledge_settings(
            session,
            project_id=str(project_id),
        )
        generation = await get_active_knowledge_generation(
            session,
            project_id=str(project_id),
            generation_id=(
                record.active_generation_id if record is not None else None
            ),
        )
    revision = record.revision if record is not None else 0
    response.headers["ETag"] = f'"{revision}"'
    return _read_model(str(project_id), record, generation)


@router.patch(
    "/projects/{project_id}/knowledge/settings",
    response_model=KnowledgeSettingsRead,
    summary="Обновить настройки базы знаний проекта",
    description=(
        "Выбирает embedding-модель, имеющую capability embeddings. Требует "
        "If-Match и Idempotency-Key. Смена модели не переключает активное "
        "поколение индекса до успешного reindex."
    ),
)
async def patch_knowledge_settings(
    project_id: UUID,
    body: KnowledgeSettingsUpdate,
    response: Response,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
) -> KnowledgeSettingsRead:
    expected_revision = _parse_if_match(if_match)
    try:
        async with session.begin():
            response_data, _ = await execute_idempotently(
                session,
                scope=f"account:{principal.account_id}",
                operation=f"project.knowledge_settings.update:{project_id}",
                key=idempotency_key,
                request_data={
                    "project_id": str(project_id),
                    "if_match": if_match,
                    "embedding_model_id": body.embedding_model_id,
                },
                action=lambda: _update_response(
                    session,
                    principal=principal,
                    project_id=str(project_id),
                    expected_revision=expected_revision,
                    embedding_model_id=body.embedding_model_id,
                ),
            )
    except EmbeddingModelUnavailableError as exc:
        raise HTTPException(
            status_code=422,
            detail=str(exc),
        ) from exc

    read_model = KnowledgeSettingsRead.model_validate(response_data)
    response.headers["ETag"] = f'"{read_model.revision}"'
    return read_model


async def _update_response(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    expected_revision: int,
    embedding_model_id: str | None,
) -> dict[str, object]:
    record = await update_knowledge_settings(
        session,
        principal=principal,
        project_id=project_id,
        expected_revision=expected_revision,
        embedding_model_id=embedding_model_id,
    )
    generation = await get_active_knowledge_generation(
        session,
        project_id=project_id,
        generation_id=(
            record.active_generation_id if record is not None else None
        ),
    )
    return _response_data(project_id, record, generation)
