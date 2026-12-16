from __future__ import annotations

import re
from datetime import datetime
from uuid import UUID, uuid4

from fastapi import APIRouter, Header, HTTPException, Response, status
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.api.dependencies import (
    DatabaseSession,
    IdempotencyKey,
    ProjectManager,
    ProjectReader,
)
from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence.access_policy import Principal, ProjectPermission
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.billing_models import LlmModel
from ai_seller_core.persistence.catalog_models import (
    KbDocument,
    KnowledgeGeneration,
    ProjectKnowledgeSettings,
)
from ai_seller_core.persistence.dialog_settings_service import (
    DialogSettingsPreconditionError,
    DialogSettingsRevisionConflictError,
)
from ai_seller_core.persistence.idempotency_service import execute_idempotently
from ai_seller_core.persistence.knowledge_chunking import split_knowledge_text
from ai_seller_core.persistence.knowledge_settings_service import (
    EmbeddingModelUnavailableError,
    KnowledgeDocumentsRequiredError,
    get_active_knowledge_generation,
    get_active_knowledge_settings,
    update_knowledge_settings,
)
from ai_seller_core.persistence.models import BackgroundJob

router = APIRouter(tags=["projects"])


class KnowledgeSettingsUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    embedding_model_id: str | None = Field(default=None, max_length=255)
    embedding_model_version: int | None = Field(default=None, ge=1)


class KnowledgeGenerationRead(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    model_id: str
    model_version: int = Field(ge=1)
    dimension: int | None = Field(default=None, gt=0)
    status: str


class KnowledgeSettingsRead(BaseModel):
    model_config = ConfigDict(extra="forbid")

    project_id: UUID
    revision: int = Field(ge=0)
    embedding_model_id: str | None
    embedding_model_version: int | None
    active_generation_id: UUID | None
    active_generation: KnowledgeGenerationRead | None
    updated_at: datetime | None


class KnowledgeReindexRead(BaseModel):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    job_id: UUID
    model_id: str
    model_version: int = Field(ge=1)
    dimension: int | None = Field(default=None, gt=0)
    status: str
    total_chunks: int = Field(ge=0)
    indexed_chunks: int = Field(ge=0)
    cancel_requested: bool
    error_code: str | None
    created_at: datetime
    completed_at: datetime | None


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
        embedding_model_version=(
            record.embedding_model_version if record is not None else None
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
                    "embedding_model_version": body.embedding_model_version,
                },
                action=lambda: _update_response(
                    session,
                    principal=principal,
                    project_id=str(project_id),
                    expected_revision=expected_revision,
                    embedding_model_id=body.embedding_model_id,
                    embedding_model_version=body.embedding_model_version,
                ),
            )
    except EmbeddingModelUnavailableError as exc:
        raise HTTPException(
            status_code=422,
            detail=str(exc),
        ) from exc
    except ValueError as exc:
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
    embedding_model_version: int | None,
) -> dict[str, object]:
    record = await update_knowledge_settings(
        session,
        principal=principal,
        project_id=project_id,
        expected_revision=expected_revision,
        embedding_model_id=embedding_model_id,
        embedding_model_version=embedding_model_version,
    )
    generation = await get_active_knowledge_generation(
        session,
        project_id=project_id,
        generation_id=(
            record.active_generation_id if record is not None else None
        ),
    )
    return _response_data(project_id, record, generation)


def _reindex_read(
    generation: KnowledgeGeneration,
    *,
    job_id: str,
) -> KnowledgeReindexRead:
    return KnowledgeReindexRead(
        id=generation.id,
        job_id=job_id,
        model_id=generation.model_id,
        model_version=generation.model_version,
        dimension=generation.dimension,
        status=generation.status,
        total_chunks=generation.total_chunks,
        indexed_chunks=generation.indexed_chunks,
        cancel_requested=generation.cancel_requested,
        error_code=generation.error_code,
        created_at=generation.created_at,
        completed_at=generation.completed_at,
    )


@router.post(
    "/projects/{project_id}/knowledge/reindex",
    response_model=KnowledgeReindexRead,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Запустить переиндексацию базы знаний проекта",
    description=(
        "Создаёт поколение индекса в рамках проекта и ставит задачу переиндексации "
        "в очередь. Активное поколение сохраняется до завершения расчёта "
        "и проверки векторов всех фрагментов."
    ),
)
async def start_knowledge_reindex(
    project_id: UUID,
    response: Response,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
) -> KnowledgeReindexRead:
    expected_revision = _parse_if_match(if_match)
    project_id_text = str(project_id)
    async with session.begin():
        await require_project_access(
            session,
            principal,
            project_id_text,
            permission=ProjectPermission.MANAGE,
        )
        current = await get_active_knowledge_settings(
            session,
            project_id=project_id_text,
        )
        current_revision = current.revision if current is not None else 0
        if current_revision != expected_revision:
            raise DialogSettingsRevisionConflictError(current_revision)
        if current is None or current.embedding_model_id is None:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail={
                    "code": "embedding_model_required",
                    "message": "Select an embedding model before starting reindex.",
                },
            )

        document_contents = list(
            (
                await session.scalars(
                    select(KbDocument.content)
                    .where(
                        KbDocument.project_id == project_id_text,
                        KbDocument.status == "active",
                        KbDocument.content.is_not(None),
                    )
                    .order_by(KbDocument.id)
                )
            ).all()
        )
        total_chunks = sum(
            len(split_knowledge_text(content))
            for content in document_contents
            if content is not None
        )
        if total_chunks == 0:
            raise KnowledgeDocumentsRequiredError(
                "Нет непустых текстов для переиндексации. Загрузите текст."
            )

        model = await session.scalar(
            select(LlmModel).where(
                LlmModel.model_id == current.embedding_model_id,
                LlmModel.version == current.embedding_model_version,
                LlmModel.is_active.is_(True),
            )
        )
        if model is None or model.capabilities.get("embeddings") is not True:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail={
                    "code": "embedding_model_unavailable",
                    "message": (
                        "The configured embedding model version is not active or unavailable."
                    ),
                },
            )

        async def _create_generation() -> dict[str, object]:
            generation_id = str(uuid4())
            generation = KnowledgeGeneration(
                id=generation_id,
                project_id=project_id_text,
                model_id=model.model_id,
                model_version=model.version,
                dimension=None,
                status="building",
                total_chunks=total_chunks,
                indexed_chunks=0,
                cancel_requested=False,
            )
            session.add(generation)
            job = await enqueue_job(
                session,
                project_id=project_id_text,
                queue="knowledge_reindex",
                kind="reindex_knowledge",
                payload={
                    "project_id": project_id_text,
                    "generation_id": generation_id,
                    "requested_by": principal.user_id,
                },
                idempotency_key=f"knowledge-reindex:{generation_id}",
                correlation_id=generation_id,
            )
            await session.flush()
            return _reindex_read(generation, job_id=job.id).model_dump(mode="json")

        response_data, _ = await execute_idempotently(
            session,
            scope=f"account:{principal.account_id}",
            operation=f"project.knowledge.reindex:{project_id_text}",
            key=idempotency_key,
            request_data={
                "project_id": project_id_text,
                "revision": expected_revision,
            },
            action=_create_generation,
        )
        response.headers["ETag"] = f'"{expected_revision}"'
    return KnowledgeReindexRead.model_validate(response_data)


@router.get(
    "/projects/{project_id}/knowledge/generations/{generation_id}",
    response_model=KnowledgeReindexRead,
    summary="Получить статус поколения индекса базы знаний проекта",
    description=(
        "Возвращает состояние, прогресс и параметры поколения индекса базы знаний. "
        "Доступ разрешён только участникам соответствующего проекта с правом чтения."
    ),
)
async def get_knowledge_generation(
    project_id: UUID,
    generation_id: UUID,
    principal: ProjectReader,
    session: DatabaseSession,
) -> KnowledgeReindexRead:
    project_id_text = str(project_id)
    async with session.begin():
        await require_project_access(
            session,
            principal,
            project_id_text,
            permission=ProjectPermission.READ,
        )
        generation = await session.scalar(
            select(KnowledgeGeneration).where(
                KnowledgeGeneration.project_id == project_id_text,
                KnowledgeGeneration.id == str(generation_id),
            )
        )
        if generation is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail={"code": "not_found"},
            )
        job = await session.scalar(
            select(BackgroundJob).where(
                BackgroundJob.project_id == project_id_text,
                BackgroundJob.kind == "reindex_knowledge",
                BackgroundJob.payload["generation_id"].astext == str(generation_id),
            )
        )
        if job is None:
            raise RuntimeError("Knowledge generation has no reindex job")
        return _reindex_read(generation, job_id=job.id)


@router.post(
    "/projects/{project_id}/knowledge/generations/{generation_id}/cancel",
    response_model=KnowledgeReindexRead,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Отменить переиндексацию базы знаний проекта",
    description=(
        "Запрашивает отмену строящегося поколения индекса базы знаний. "
        "Рабочий процесс завершает отмену между пакетами; активное поколение сохраняется."
    ),
)
async def cancel_knowledge_generation(
    project_id: UUID,
    generation_id: UUID,
    principal: ProjectManager,
    session: DatabaseSession,
) -> KnowledgeReindexRead:
    project_id_text = str(project_id)
    async with session.begin():
        await require_project_access(
            session,
            principal,
            project_id_text,
            permission=ProjectPermission.MANAGE,
        )
        generation = await session.scalar(
            select(KnowledgeGeneration)
            .where(
                KnowledgeGeneration.project_id == project_id_text,
                KnowledgeGeneration.id == str(generation_id),
            )
            .with_for_update()
        )
        if generation is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail={"code": "not_found"},
            )
        if generation.status not in {"building", "cancelled"}:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail={"code": "knowledge_generation_not_building"},
            )
        if generation.status == "building":
            generation.cancel_requested = True
        job = await session.scalar(
            select(BackgroundJob).where(
                BackgroundJob.project_id == project_id_text,
                BackgroundJob.kind == "reindex_knowledge",
                BackgroundJob.payload["generation_id"].astext == str(generation_id),
            )
        )
        if job is None:
            raise RuntimeError("Knowledge generation has no reindex job")
        return _reindex_read(generation, job_id=job.id)
