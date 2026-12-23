from __future__ import annotations

import re
from datetime import UTC, datetime
from decimal import Decimal
from typing import Annotated, Literal
from uuid import UUID, uuid4

from fastapi import APIRouter, Header, HTTPException, Query, Request, Response, Security, status
from pydantic import BaseModel, ConfigDict, Field, field_validator
from sqlalchemy import select, tuple_
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.api.auth import get_current_principal
from ai_seller_core.api.dependencies import (
    DatabaseSession,
    IdempotencyKey,
    ProjectManager,
    ProjectReader,
)
from ai_seller_core.core.config import get_settings
from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence import knowledge_service as service
from ai_seller_core.persistence.access_policy import Principal, ProjectPermission
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.catalog_models import (
    KbDocument,
    KnowledgeGeneration,
    ProjectKnowledgeSettings,
)
from ai_seller_core.persistence.catalog_pipeline_models import CatalogGeneration
from ai_seller_core.persistence.dialog_settings_service import (
    DialogSettingsPreconditionError,
    DialogSettingsRevisionConflictError,
)
from ai_seller_core.persistence.idempotency_service import execute_idempotently
from ai_seller_core.persistence.knowledge_service import (
    RAG_SETTING_DEFAULTS,
    EmbeddingModelUnavailableError,
    KnowledgeDocumentsRequiredError,
    embedding_domain_state,
    estimate_embedding_rebuild,
    get_active_knowledge_generation,
    get_active_knowledge_settings,
    require_embedding_model,
    update_knowledge_settings,
)
from ai_seller_core.persistence.models import BackgroundJob, Project
from ai_seller_core.persistence.price_service import precondition
from ai_seller_core.persistence.prices import catalog_reindex_read, request_catalog_reindex
from ai_seller_core.prices.schemas import EmptyCommand

router = APIRouter(tags=["knowledge"])


class KnowledgeSettingsUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)

    embedding_model_id: str | None = Field(default=None, max_length=255)
    embedding_model_version: int | None = Field(default=None, ge=1)
    rag_mode: Literal["always", "auto", "on_demand"] = "auto"
    search_type: Literal["vector", "keyword", "hybrid"] = "vector"
    relevance_threshold: float = Field(default=0.7, ge=0, le=1)
    max_chunks: int = Field(default=5, ge=1, le=5)
    max_chunk_chars: int = Field(default=1200, ge=1, le=1200)
    token_budget: int = Field(default=4000, ge=1, le=4000)


class SearchIntegrityRead(BaseModel):
    search_checked_at: datetime | None = None
    search_integrity_status: Literal["unknown", "ok", "mismatch", "unavailable"] = "unknown"
    search_integrity_error: str | None = None


def _integrity(generation):
    return {
        "search_checked_at": getattr(generation, "search_checked_at", None),
        "search_integrity_status": getattr(generation, "search_integrity_status", None)
        or "unknown",
        "search_integrity_error": getattr(generation, "search_integrity_error", None),
    }


class KnowledgeGenerationRead(SearchIntegrityRead):
    model_config = ConfigDict(extra="forbid")

    id: UUID
    model_id: str
    model_version: int = Field(ge=1)
    dimension: int | None = Field(default=None, gt=0)
    status: str


class CatalogGenerationStateRead(SearchIntegrityRead):
    model_config = ConfigDict(extra="forbid", from_attributes=True)
    id: UUID
    model_id: str | None
    model_version: int | None
    status: str
    dimension: int | None
    target_revision: int
    total_products: int
    indexed_products: int


class KnowledgeSettingsRead(BaseModel):
    model_config = ConfigDict(extra="forbid")

    project_id: UUID
    revision: int = Field(ge=0)
    embedding_model_id: str | None
    embedding_model_version: int | None
    active_generation_id: UUID | None
    active_generation: KnowledgeGenerationRead | None
    updated_at: datetime | None
    selected_model_available: bool = False
    knowledge_reindex_required: bool = False
    catalog_reindex_required: bool = False
    catalog_active_generation: CatalogGenerationStateRead | None = None
    rag_mode: Literal["always", "auto", "on_demand"] = "auto"
    search_type: Literal["vector", "keyword", "hybrid"] = "vector"
    relevance_threshold: float = Field(default=0.7, ge=0, le=1)
    max_chunks: int = Field(default=5, ge=1, le=5)
    max_chunk_chars: int = Field(default=1200, ge=1, le=1200)
    token_budget: int = Field(default=4000, ge=1, le=4000)


class KnowledgeReindexRead(SearchIntegrityRead):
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
    domain_state: dict | None = None,
) -> KnowledgeSettingsRead:
    state = domain_state or {}
    catalog = state.get("catalog_active_generation")
    return KnowledgeSettingsRead(
        selected_model_available=state.get("selected_model_available", False),
        knowledge_reindex_required=state.get("knowledge_reindex_required", False),
        catalog_reindex_required=state.get("catalog_reindex_required", False),
        catalog_active_generation=CatalogGenerationStateRead.model_validate(catalog)
        if catalog
        else None,
        project_id=project_id,
        revision=record.revision if record is not None else 0,
        embedding_model_id=(record.embedding_model_id if record is not None else None),
        embedding_model_version=(record.embedding_model_version if record is not None else None),
        active_generation_id=(record.active_generation_id if record is not None else None),
        active_generation=(
            KnowledgeGenerationRead(
                **_integrity(generation),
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
        **{
            name: getattr(record, name) if record is not None else default
            for name, default in RAG_SETTING_DEFAULTS.items()
        },
    )


def _response_data(
    project_id: str,
    record: ProjectKnowledgeSettings | None,
    generation: KnowledgeGeneration | None,
    domain_state: dict | None = None,
) -> dict[str, object]:
    return _read_model(project_id, record, generation, domain_state).model_dump(mode="json")


def _parse_if_match(value: str | None) -> int:
    if value is None:
        raise DialogSettingsPreconditionError("If-Match header is required")
    match = re.fullmatch(r'"(0|[1-9][0-9]*)"', value.strip())
    if match is None:
        raise DialogSettingsPreconditionError('If-Match must be a quoted revision, for example "0"')
    return int(match.group(1))


@router.get(
    "/projects/{project_id}/agent/embedding-settings",
    response_model=KnowledgeSettingsRead,
    summary="Получить общую embedding-модель агента",
    description=(
        "Возвращает общий выбор модели, revision и независимые активные поколения "
        "каталога и БЗ. Не запускает оплату или переиндексацию."
    ),
)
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
            generation_id=(record.active_generation_id if record is not None else None),
        )
        domain_state = await embedding_domain_state(
            session, project_id=str(project_id), record=record
        )
    revision = record.revision if record is not None else 0
    response.headers["ETag"] = f'"{revision}"'
    response.headers["Cache-Control"] = "no-store"
    return _read_model(str(project_id), record, generation, domain_state)


@router.patch(
    "/projects/{project_id}/agent/embedding-settings",
    response_model=KnowledgeSettingsRead,
    summary="Выбрать общую embedding-модель агента",
    description=(
        "Сохраняет одну модель для каталога и БЗ. Пустое тело инициализирует default, "
        "пара null явно очищает выбор. Требует If-Match и Idempotency-Key; "
        "платная перестройка запускается отдельно."
    ),
)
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
    rag_fields = {
        name: getattr(body, name) for name in RAG_SETTING_DEFAULTS if name in body.model_fields_set
    }
    preserve_embedding = bool(rag_fields) and not (
        {"embedding_model_id", "embedding_model_version"} & body.model_fields_set
    )
    try:
        async with session.begin():
            await require_project_access(
                session, principal, str(project_id), permission=ProjectPermission.MANAGE
            )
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
                    "initialize_default": not body.model_fields_set,
                    **(
                        {"rag_settings": rag_fields, "preserve_embedding": preserve_embedding}
                        if rag_fields
                        else {}
                    ),
                },
                action=lambda: _update_response(
                    session,
                    principal=principal,
                    project_id=str(project_id),
                    expected_revision=expected_revision,
                    embedding_model_id=body.embedding_model_id,
                    embedding_model_version=body.embedding_model_version,
                    initialize_default=not body.model_fields_set,
                    rag_settings=rag_fields,
                    preserve_embedding=preserve_embedding,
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
    initialize_default: bool = False,
    rag_settings: dict | None = None,
    preserve_embedding: bool = False,
) -> dict[str, object]:
    record = await update_knowledge_settings(
        session,
        principal=principal,
        project_id=project_id,
        expected_revision=expected_revision,
        embedding_model_id=embedding_model_id,
        embedding_model_version=embedding_model_version,
        initialize_default=initialize_default,
        rag_settings=rag_settings,
        preserve_embedding=preserve_embedding,
    )
    generation = await get_active_knowledge_generation(
        session,
        project_id=project_id,
        generation_id=(record.active_generation_id if record is not None else None),
    )
    return _response_data(
        project_id,
        record,
        generation,
        await embedding_domain_state(session, project_id=project_id, record=record),
    )


def _reindex_read(
    generation: KnowledgeGeneration,
    *,
    job_id: str,
) -> KnowledgeReindexRead:
    return KnowledgeReindexRead(
        **_integrity(generation),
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


class KnowledgeReindexRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")
    maximum_cost: Decimal = Field(ge=0, max_digits=24, decimal_places=8)
    source_revision: str = Field(pattern=r"^[0-9a-f]{64}$")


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
    body: KnowledgeReindexRequest,
    response: Response,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
) -> KnowledgeReindexRead:
    expected_revision = _parse_if_match(if_match)
    project_id_text = str(project_id)
    try:
        async with session.begin():
            await require_project_access(
                session, principal, project_id_text, permission=ProjectPermission.MANAGE
            )
            project = await session.scalar(
                select(Project).where(Project.id == project_id_text).with_for_update()
            )
            if project.status != "active":
                raise HTTPException(409, detail={"code": "project_not_active"})

            async def _create_generation():
                await service.check_access(
                    session,
                    account_id=project.account_id,
                    action="knowledge_base",
                    project_id=project_id_text,
                )
                current = await get_active_knowledge_settings(session, project_id=project_id_text)
                revision = current.revision if current else 0
                if revision != expected_revision:
                    raise DialogSettingsRevisionConflictError(revision)
                if current is None or current.embedding_model_id is None:
                    raise HTTPException(422, detail={"code": "embedding_model_required"})
                model = await require_embedding_model(
                    session, current.embedding_model_id, current.embedding_model_version
                )
                if (
                    await service.knowledge_source_revision(session, project_id_text)
                    != body.source_revision
                ):
                    raise service.KnowledgeSourceChangedError()
                if await session.scalar(
                    select(KnowledgeGeneration.id)
                    .where(
                        KnowledgeGeneration.project_id == project_id_text,
                        KnowledgeGeneration.status == "building",
                        KnowledgeGeneration.cancel_requested.is_(False),
                    )
                    .limit(1)
                ):
                    raise HTTPException(
                        409, detail={"code": "knowledge_generation_already_building"}
                    )
                quote = await estimate_embedding_rebuild(
                    session,
                    project_id=project_id_text,
                    expected_revision=expected_revision,
                    domains=["knowledge"],
                )
                total_chunks = quote["items"][0]["items"]
                if not total_chunks:
                    raise KnowledgeDocumentsRequiredError("No nonempty knowledge documents")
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
                    maximum_cost=body.maximum_cost,
                    manifest={"approved_source_revision": body.source_revision},
                )
                session.add(generation)
                job = await enqueue_job(
                    session,
                    project_id=project_id_text,
                    queue="knowledge_reindex",
                    kind="reindex_knowledge",
                    payload={"generation_id": generation_id, "requested_by": principal.user_id},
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
                    **body.model_dump(mode="json"),
                },
                action=_create_generation,
            )
            response.headers["ETag"] = f'"{expected_revision}"'
    except EmbeddingModelUnavailableError as exc:
        raise HTTPException(422, detail={"code": "embedding_model_unavailable"}) from exc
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


class EmbeddingEstimateRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    domains: list[Literal["catalog", "knowledge"]] = Field(
        default=["catalog", "knowledge"], min_length=1, max_length=2
    )

    @field_validator("domains")
    @classmethod
    def unique_domains(cls, value):
        if len(set(value)) != len(value):
            raise ValueError("domains must be unique")
        return value


class EmbeddingDomainEstimate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    domain: Literal["catalog", "knowledge"]
    items: int = Field(ge=0)
    maximum_input_tokens: int = Field(ge=0)
    maximum_cost: str


class EmbeddingEstimateRead(BaseModel):
    source_revision: str
    model_config = ConfigDict(extra="forbid")
    revision: int
    model_id: str
    model_version: int
    price_version: int
    estimate_kind: Literal["context_window_reserve_upper_bound"]
    price_is_fixed: Literal[False]
    items: list[EmbeddingDomainEstimate]


class CatalogReindexRead(CatalogGenerationStateRead):
    job_id: UUID
    cancel_requested: bool
    error_code: str | None
    created_at: datetime
    completed_at: datetime | None
    job_status: str
    execution_available: bool


class CatalogGenerationListRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    items: list[CatalogGenerationStateRead]
    next_cursor: UUID | None


@router.post(
    "/projects/{project_id}/agent/embedding-settings/reindex/estimate",
    response_model=EmbeddingEstimateRead,
    summary="Оценить резерв на перестройку поисковых индексов",
    description=(
        "Считает верхнюю границу по текущему тарифу и context window без вызова модели, "
        "резерва средств и создания jobs. Требует If-Match общей настройки. "
        "Тариф при последующем платном вызове выбирается заново."
    ),
)
async def estimate_reindex(
    project_id: UUID,
    body: EmbeddingEstimateRequest,
    principal: ProjectManager,
    session: DatabaseSession,
    if_match: str | None = Header(default=None, alias="If-Match"),
) -> EmbeddingEstimateRead:
    revision = _parse_if_match(if_match)
    try:
        async with session.begin():
            await require_project_access(
                session, principal, str(project_id), permission=ProjectPermission.MANAGE
            )
            await session.scalar(
                select(Project.id).where(Project.id == str(project_id)).with_for_update()
            )
            result = await estimate_embedding_rebuild(
                session,
                project_id=str(project_id),
                expected_revision=revision,
                domains=body.domains,
            )
    except service.KnowledgeDocumentsProcessingError:
        raise
    except ValueError as exc:
        raise HTTPException(422, detail={"code": "embedding_estimate_unavailable"}) from exc
    return EmbeddingEstimateRead.model_validate(result)


@router.post(
    "/projects/{project_id}/catalog/reindex",
    response_model=CatalogReindexRead,
    status_code=202,
    summary="Запросить перестройку поиска каталога",
    description=(
        "Создаёт независимое поколение и durable задание каталога. Требует If-Match "
        "общей настройки и Idempotency-Key. Действующий индекс не переключается. "
        "При отсутствии выбранной embedding-модели строит бесплатный keyword-индекс. "
        "Фоновый исполнитель строит новое поколение, проверяет полноту и только затем "
        "атомарно переключает активное поколение каталога."
    ),
)
async def start_catalog_reindex(
    project_id: UUID,
    body: EmptyCommand,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
) -> CatalogReindexRead:
    revision = _parse_if_match(if_match)
    try:
        async with session.begin():
            await require_project_access(
                session, principal, str(project_id), permission=ProjectPermission.MANAGE
            )
            result, _ = await execute_idempotently(
                session,
                scope=f"account:{principal.account_id}",
                operation=f"project.catalog.reindex:{project_id}",
                key=idempotency_key,
                request_data={"revision": revision},
                action=lambda: request_catalog_reindex(
                    session,
                    principal=principal,
                    project_id=str(project_id),
                    expected_revision=revision,
                ),
            )
    except EmbeddingModelUnavailableError as exc:
        raise HTTPException(422, detail={"code": "embedding_model_unavailable"}) from exc
    return CatalogReindexRead.model_validate(result)


async def _catalog_generation(session, project_id, generation_id, *, lock=False):
    query = select(CatalogGeneration).where(
        CatalogGeneration.project_id == project_id, CatalogGeneration.id == generation_id
    )
    generation = await session.scalar(query.with_for_update() if lock else query)
    if generation is None:
        raise HTTPException(404, detail={"code": "not_found"})
    job = await session.scalar(
        select(BackgroundJob).where(
            BackgroundJob.project_id == project_id,
            BackgroundJob.kind.in_(["reindex_catalog", "catalog_sync_revision"]),
            (BackgroundJob.id == generation.executor_job_id)
            if generation.executor_job_id
            else (BackgroundJob.payload["generation_id"].astext == generation_id),
        )
    )
    if job is None:
        raise HTTPException(503, detail={"code": "catalog_generation_progress_unavailable"})
    return generation, job


@router.get(
    "/projects/{project_id}/catalog/generations",
    response_model=CatalogGenerationListRead,
    summary="Получить список поколений каталога",
    description=(
        "Возвращает поколения только выбранного проекта с прогрессом и моделью. "
        "Позволяет восстановить экран индексации после перезагрузки. "
        "Подробности и ошибки — в карточке поколения."
    ),
)
async def list_catalog_generations(
    project_id: UUID,
    principal: ProjectReader,
    session: DatabaseSession,
    limit: int = Query(default=20, ge=1, le=100),
    cursor: UUID | None = None,
) -> CatalogGenerationListRead:
    async with session.begin():
        await require_project_access(
            session, principal, str(project_id), permission=ProjectPermission.READ
        )
        query = select(CatalogGeneration).where(CatalogGeneration.project_id == str(project_id))
        if cursor:
            query = query.where(CatalogGeneration.id > str(cursor))
        rows = list(
            (await session.scalars(query.order_by(CatalogGeneration.id).limit(limit + 1))).all()
        )
        return CatalogGenerationListRead(
            items=[CatalogGenerationStateRead.model_validate(row) for row in rows[:limit]],
            next_cursor=rows[limit - 1].id if len(rows) > limit else None,
        )


@router.get(
    "/projects/{project_id}/catalog/generations/{generation_id}",
    response_model=CatalogReindexRead,
    summary="Получить прогресс поколения каталога",
    description="Возвращает модель, состояние и прогресс поколения только внутри проекта.",
)
async def get_catalog_generation(
    project_id: UUID,
    generation_id: UUID,
    principal: ProjectReader,
    session: DatabaseSession,
) -> CatalogReindexRead:
    async with session.begin():
        await require_project_access(
            session, principal, str(project_id), permission=ProjectPermission.READ
        )
        generation, job = await _catalog_generation(session, str(project_id), str(generation_id))
        return CatalogReindexRead.model_validate(catalog_reindex_read(generation, job))


@router.post(
    "/projects/{project_id}/catalog/generations/{generation_id}/cancel",
    response_model=CatalogReindexRead,
    status_code=202,
    summary="Отменить перестройку каталога",
    description=(
        "Отменяет ещё не начатое поколение либо выставляет запрос отмены для worker. "
        "Действующее поколение каталога и база знаний сохраняются."
    ),
)
async def cancel_catalog_generation(
    project_id: UUID,
    generation_id: UUID,
    principal: ProjectManager,
    session: DatabaseSession,
) -> CatalogReindexRead:
    async with session.begin():
        await require_project_access(
            session, principal, str(project_id), permission=ProjectPermission.MANAGE
        )
        await session.scalar(
            select(Project.id).where(Project.id == str(project_id)).with_for_update(key_share=True)
        )
        generation, job = await _catalog_generation(
            session, str(project_id), str(generation_id), lock=True
        )
        if generation.status not in {"building", "cancelled"}:
            raise HTTPException(409, detail={"code": "catalog_generation_not_building"})
        generation.cancel_requested = True
        if generation.status == "building" and job.status == "pending" and job.attempts == 0:
            generation.status = "cancelled"
            generation.completed_at = datetime.now(UTC)
            job.status = "completed"
        await session.flush()
        return CatalogReindexRead.model_validate(catalog_reindex_read(generation, job))


Reader = Annotated[Principal, Security(get_current_principal)]


class DocumentRead(BaseModel):
    id: UUID
    source_key: str
    filename: str
    title: str | None
    format: str | None
    size_bytes: int | None
    checksum_sha256: str | None
    version: int
    status: str
    error_code: str | None
    operation_id: UUID | None
    source_metadata: dict
    created_at: datetime
    updated_at: datetime


class DocumentList(BaseModel):
    items: list[DocumentRead]
    next_cursor: str | None


class DocumentAccepted(BaseModel):
    document_id: UUID
    operation_id: UUID
    version: int
    status: str


@router.get(
    "/projects/{project_id}/knowledge/documents",
    response_model=DocumentList,
    summary="Получить список документов базы знаний",
    description="Возвращает документы проекта с пагинацией и состоянием обработки.",
)
async def list_documents(
    project_id: UUID,
    principal: Reader,
    session: DatabaseSession,
    limit: int = Query(default=20, ge=1, le=100),
    cursor: str | None = None,
):
    async with session.begin():
        await service.authorize(session, principal, str(project_id))
        query = select(KbDocument).where(
            KbDocument.project_id == str(project_id), KbDocument.deleted_at.is_(None)
        )
        if cursor:
            try:
                stamp, identifier = cursor.rsplit("|", 1)
                created = datetime.fromisoformat(stamp)
                if created.tzinfo is None:
                    raise ValueError
                identifier = str(UUID(identifier))
            except ValueError:
                service.fail(422, "invalid_cursor")
            query = query.where(
                tuple_(KbDocument.created_at, KbDocument.id) > (created, identifier)
            )
        rows = (
            await session.scalars(
                query.order_by(KbDocument.created_at, KbDocument.id).limit(limit + 1)
            )
        ).all()
        page = rows[:limit]
        return {
            "items": [service.read_document(r) for r in page],
            "next_cursor": (
                f"{page[-1].created_at.isoformat()}|{page[-1].id}" if len(rows) > limit else None
            ),
        }


@router.get(
    "/projects/{project_id}/knowledge/documents/{document_id}",
    response_model=DocumentRead,
    summary="Получить состояние документа базы знаний",
    description="Возвращает метаданные и ETag версии без оригинала и закрытого storage key.",
)
async def get_document(
    project_id: UUID,
    document_id: UUID,
    response: Response,
    principal: Reader,
    session: DatabaseSession,
):
    async with session.begin():
        await service.authorize(session, principal, str(project_id))
        row = await service.get_document(session, str(project_id), str(document_id))
        response.headers["ETag"] = f'"{row.version}"'
        response.headers["Cache-Control"] = "no-store"
        return service.read_document(row)


class DocumentCreate(BaseModel):
    model_config = {"extra": "forbid", "strict": True}
    upload_id: str
    title: str | None = None
    replaces_document_id: str | None = None


@router.post(
    "/projects/{project_id}/knowledge/documents",
    response_model=DocumentAccepted,
    status_code=202,
    summary="Добавить загруженный файл в базу знаний",
    description="Принимает upload_id готового файла из общего приемника и создаёт документ БЗ.",
)
async def create_document(
    project_id: UUID,
    body: DocumentCreate,
    request: Request,
    response: Response,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
):
    settings = getattr(request.app.state, "settings", None) or get_settings()
    expected = precondition(if_match) if body.replaces_document_id else None
    async with session.begin():
        data = await service.attach_document(
            session,
            principal,
            str(project_id),
            body,
            expected=expected,
            key=idempotency_key,
            settings=settings,
        )
        response.headers["Location"] = "/api/v1/operations/" + data["operation_id"]
        return data


@router.delete(
    "/projects/{project_id}/knowledge/documents/{document_id}",
    response_model=DocumentAccepted,
    status_code=202,
    summary="Удалить документ базы знаний со всеми версиями",
    description=(
        "Немедленно закрывает выдачу всех версий "
        "и ставит подтверждаемую очистку в очередь."
    ),
)
async def delete_document(
    project_id: UUID,
    document_id: UUID,
    response: Response,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
):
    expected = precondition(if_match)
    async with session.begin():
        data = await service.request_document_deletion(
            session,
            principal,
            str(project_id),
            str(document_id),
            expected=expected,
            key=idempotency_key,
        )
        response.headers["Location"] = "/api/v1/operations/" + data["operation_id"]
        return data
