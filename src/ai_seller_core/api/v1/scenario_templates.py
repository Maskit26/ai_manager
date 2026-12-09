from collections.abc import Awaitable, Callable
from typing import Any, Literal
from uuid import UUID

from fastapi import APIRouter, HTTPException, Query, status
from sqlalchemy import select

from ai_seller_core.api.dependencies import (
    AgentReader,
    AgentWriter,
    DatabaseSession,
    IdempotencyKey,
    PlatformAdmin,
)
from ai_seller_core.api.v1.schemas import (
    COMMON_ERROR_RESPONSES,
    ScenarioTemplateCreateRequest,
    ScenarioTemplateDetailResponse,
    ScenarioTemplateInstallationRead,
    ScenarioTemplateInstallRequest,
    ScenarioTemplateListResponse,
    ScenarioTemplatePublishRequest,
    ScenarioTemplateRead,
    ScenarioTemplateUpdateRequest,
    ScenarioTemplateVersionCreateRequest,
    ScenarioTemplateVersionRead,
)
from ai_seller_core.persistence.idempotency_service import execute_idempotently
from ai_seller_core.persistence.models import Agent
from ai_seller_core.persistence.scenario_template_service import (
    TemplateReplacementConfirmationRequired,
    create_platform_template,
    create_platform_template_version,
    create_project_template,
    create_project_template_version,
    get_platform_template,
    get_project_template,
    install_scenario_template,
    list_platform_templates,
    list_project_templates,
    publish_platform_template_version,
    publish_project_template_version,
    update_project_template,
)

router = APIRouter(
    tags=["scenario templates"],
    responses=COMMON_ERROR_RESPONSES,
)
platform_router = APIRouter(
    prefix="/platform/scenario-templates",
    tags=["platform scenario templates"],
    responses=COMMON_ERROR_RESPONSES,
)
catalog_platform_router = APIRouter(
    prefix="/platform/templates",
    tags=["platform templates"],
    responses=COMMON_ERROR_RESPONSES,
)


async def _execute_project_write(
    session: DatabaseSession,
    *,
    principal: AgentWriter,
    operation: str,
    idempotency_key: str,
    request_data: dict[str, Any],
    action: Callable[[], Awaitable[dict[str, Any]]],
) -> dict[str, Any]:
    async with session.begin():
        response_data, _ = await execute_idempotently(
            session,
            scope=f"account:{principal.account_id}",
            operation=operation,
            key=idempotency_key,
            request_data=request_data,
            action=action,
        )
    return response_data


async def _execute_platform_write(
    session: DatabaseSession,
    *,
    operation: str,
    idempotency_key: str,
    request_data: dict[str, Any],
    action: Callable[[], Awaitable[dict[str, Any]]],
) -> dict[str, Any]:
    async with session.begin():
        response_data, _ = await execute_idempotently(
            session,
            scope="platform",
            operation=operation,
            key=idempotency_key,
            request_data=request_data,
            action=action,
        )
    return response_data


@router.get(
    "/templates",
    response_model=ScenarioTemplateListResponse,
    summary="Список общих шаблонов",
    description=(
        "Возвращает опубликованные шаблоны общего каталога, с необязательным фильтром type."
    ),
)
@router.get(
    "/scenario-templates",
    response_model=ScenarioTemplateListResponse,
    summary="Список общих шаблонов",
    description=(
        "Возвращает опубликованные версии шаблонов общего каталога для tenant-пользователя."
    ),
)
async def list_shared_scenario_templates(
    principal: AgentReader,
    session: DatabaseSession,
    template_type: Literal["agent", "scenario", "skill"] | None = Query(
        default=None,
        alias="type",
    ),
) -> ScenarioTemplateListResponse:
    templates = await list_platform_templates(
        session,
        principal=principal,
        template_type=template_type,
    )
    return ScenarioTemplateListResponse(
        items=[ScenarioTemplateRead.model_validate(template) for template in templates]
    )


@router.get(
    "/templates/{template_id}",
    response_model=ScenarioTemplateDetailResponse,
    summary="Общий шаблон и опубликованные версии",
    description="Возвращает метаданные общего шаблона и только опубликованные версии.",
)
@router.get(
    "/scenario-templates/{template_id}",
    response_model=ScenarioTemplateDetailResponse,
    summary="Общий шаблон и опубликованные версии",
    description="Возвращает метаданные общего шаблона и только опубликованные версии.",
)
async def get_shared_scenario_template(
    template_id: UUID,
    principal: AgentReader,
    session: DatabaseSession,
) -> ScenarioTemplateDetailResponse:
    template, versions = await get_platform_template(
        session,
        principal=principal,
        template_id=str(template_id),
    )
    return ScenarioTemplateDetailResponse(
        template=ScenarioTemplateRead.model_validate(template),
        versions=[ScenarioTemplateVersionRead.model_validate(version) for version in versions],
    )


@router.get(
    "/projects/{project_id}/scenario-templates",
    response_model=ScenarioTemplateListResponse,
    summary="Список шаблонов проекта",
    description="Возвращает шаблоны, принадлежащие указанному проекту.",
)
async def list_project_scenario_templates(
    project_id: UUID,
    principal: AgentReader,
    session: DatabaseSession,
) -> ScenarioTemplateListResponse:
    templates = await list_project_templates(
        session,
        principal=principal,
        project_id=str(project_id),
    )
    return ScenarioTemplateListResponse(
        items=[ScenarioTemplateRead.model_validate(template) for template in templates]
    )


@router.post(
    "/projects/{project_id}/scenario-templates",
    response_model=ScenarioTemplateRead,
    status_code=status.HTTP_201_CREATED,
    summary="Создать шаблон проекта",
    description="Создаёт приватный шаблон в проекте; требуется agents:write и Idempotency-Key.",
)
async def create_project_scenario_template(
    project_id: UUID,
    request: ScenarioTemplateCreateRequest,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> ScenarioTemplateRead:
    if request.template_type != "scenario":
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Project-scoped templates currently support only scenario templates.",
        )

    async def action() -> dict[str, Any]:
        template = await create_project_template(
            session,
            principal=principal,
            project_id=str(project_id),
            name=request.name,
            description=request.description,
            template_type=request.template_type,
        )
        return ScenarioTemplateRead.model_validate(template).model_dump(mode="json")

    response_data = await _execute_project_write(
        session,
        principal=principal,
        operation=f"scenario_templates.project.create:{project_id}",
        idempotency_key=idempotency_key,
        request_data={
            "project_id": str(project_id),
            **request.model_dump(mode="json"),
        },
        action=action,
    )
    return ScenarioTemplateRead.model_validate(response_data)


@router.get(
    "/projects/{project_id}/scenario-templates/{template_id}",
    response_model=ScenarioTemplateDetailResponse,
    summary="Прочитать шаблон проекта",
    description="Возвращает метаданные шаблона проекта и все его draft/published версии.",
)
async def get_project_scenario_template(
    project_id: UUID,
    template_id: UUID,
    principal: AgentReader,
    session: DatabaseSession,
) -> ScenarioTemplateDetailResponse:
    template, versions = await get_project_template(
        session,
        principal=principal,
        project_id=str(project_id),
        template_id=str(template_id),
    )
    return ScenarioTemplateDetailResponse(
        template=ScenarioTemplateRead.model_validate(template),
        versions=[ScenarioTemplateVersionRead.model_validate(version) for version in versions],
    )


@router.patch(
    "/projects/{project_id}/scenario-templates/{template_id}",
    response_model=ScenarioTemplateRead,
    summary="Изменить метаданные шаблона проекта",
    description=(
        "Изменяет имя и/или описание шаблона проекта; требуется agents:write и Idempotency-Key."
    ),
)
async def patch_project_scenario_template(
    project_id: UUID,
    template_id: UUID,
    request: ScenarioTemplateUpdateRequest,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> ScenarioTemplateRead:
    changes = request.model_dump(exclude_unset=True)

    async def action() -> dict[str, Any]:
        template = await update_project_template(
            session,
            principal=principal,
            project_id=str(project_id),
            template_id=str(template_id),
            changes=changes,
        )
        return ScenarioTemplateRead.model_validate(template).model_dump(mode="json")

    response_data = await _execute_project_write(
        session,
        principal=principal,
        operation="scenario_templates.project.update",
        idempotency_key=idempotency_key,
        request_data={
            "project_id": str(project_id),
            "template_id": str(template_id),
            "changes": changes,
        },
        action=action,
    )
    return ScenarioTemplateRead.model_validate(response_data)


@router.post(
    "/projects/{project_id}/scenario-templates/{template_id}/versions",
    response_model=ScenarioTemplateVersionRead,
    status_code=status.HTTP_201_CREATED,
    summary="Создать версию шаблона проекта",
    description="Создаёт валидированную draft-версию; публикация выполняется отдельной операцией.",
)
async def create_project_scenario_template_version(
    project_id: UUID,
    template_id: UUID,
    request: ScenarioTemplateVersionCreateRequest,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> ScenarioTemplateVersionRead:
    async def action() -> dict[str, Any]:
        version = await create_project_template_version(
            session,
            principal=principal,
            project_id=str(project_id),
            template_id=str(template_id),
            scenario_graph=request.scenario_graph,
            payload=request.payload,
            kind=request.kind,
        )
        return ScenarioTemplateVersionRead.model_validate(version).model_dump(mode="json")

    response_data = await _execute_project_write(
        session,
        principal=principal,
        operation="scenario_templates.project.version.create",
        idempotency_key=idempotency_key,
        request_data={
            "project_id": str(project_id),
            "template_id": str(template_id),
            **request.model_dump(mode="json"),
        },
        action=action,
    )
    return ScenarioTemplateVersionRead.model_validate(response_data)


@router.post(
    "/projects/{project_id}/scenario-templates/{template_id}/publish",
    response_model=ScenarioTemplateVersionRead,
    summary="Опубликовать версию шаблона проекта",
    description=(
        "Публикует draft-версию проектного шаблона; требуется agents:write и Idempotency-Key."
    ),
)
async def publish_project_scenario_template_version(
    project_id: UUID,
    template_id: UUID,
    request: ScenarioTemplatePublishRequest,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> ScenarioTemplateVersionRead:
    async def action() -> dict[str, Any]:
        version = await publish_project_template_version(
            session,
            principal=principal,
            project_id=str(project_id),
            template_id=str(template_id),
            version=request.version,
        )
        return ScenarioTemplateVersionRead.model_validate(version).model_dump(mode="json")

    response_data = await _execute_project_write(
        session,
        principal=principal,
        operation="scenario_templates.project.publish",
        idempotency_key=idempotency_key,
        request_data={
            "project_id": str(project_id),
            "template_id": str(template_id),
            **request.model_dump(mode="json"),
        },
        action=action,
    )
    return ScenarioTemplateVersionRead.model_validate(response_data)


@router.post(
    "/projects/{project_id}/agent/draft/template-installations",
    response_model=ScenarioTemplateInstallationRead,
    status_code=status.HTTP_201_CREATED,
    summary="Установить шаблон в draft агента",
    description="Устанавливает опубликованную типизированную копию шаблона в draft агента.",
)
@router.post(
    "/projects/{project_id}/agent/draft/scenario-template-installations",
    response_model=ScenarioTemplateInstallationRead,
    status_code=status.HTTP_201_CREATED,
    summary="Установить шаблон в draft агента",
    description=(
        "Устанавливает указанную опубликованную версию как независимую копию в draft "
        "единственного агента проекта; требуется agents:write и Idempotency-Key."
    ),
)
async def install_project_scenario_template(
    project_id: UUID,
    request: ScenarioTemplateInstallRequest,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> ScenarioTemplateInstallationRead:
    async def action() -> dict[str, Any]:
        agent_id = await session.scalar(select(Agent.id).where(Agent.project_id == str(project_id)))
        if agent_id is None:
            raise LookupError("Agent not found")
        try:
            installation = await install_scenario_template(
                session,
                principal=principal,
                project_id=str(project_id),
                agent_id=agent_id,
                template_id=str(request.template_id),
                version=request.version,
                confirm_replace=request.confirm_replace,
            )
        except TemplateReplacementConfirmationRequired as exc:
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail={"code": "confirmation_required", "message": str(exc)},
            ) from exc
        return ScenarioTemplateInstallationRead.model_validate(installation).model_dump(mode="json")

    response_data = await _execute_project_write(
        session,
        principal=principal,
        operation=f"scenario_templates.install:{project_id}",
        idempotency_key=idempotency_key,
        request_data={
            "project_id": str(project_id),
            **request.model_dump(mode="json"),
        },
        action=action,
    )
    return ScenarioTemplateInstallationRead.model_validate(response_data)


@catalog_platform_router.post(
    "",
    response_model=ScenarioTemplateRead,
    status_code=status.HTTP_201_CREATED,
    summary="Создать общий шаблон",
    description="Создаёт шаблон общего каталога; доступен только platform admin.",
)
@platform_router.post(
    "",
    response_model=ScenarioTemplateRead,
    status_code=status.HTTP_201_CREATED,
    summary="Создать общий шаблон",
    description=(
        "Создаёт шаблон общего каталога; доступен только platform admin "
        "с настроенным PLATFORM_ADMIN_API_KEY и Idempotency-Key."
    ),
)
async def create_shared_scenario_template(
    request: ScenarioTemplateCreateRequest,
    principal: PlatformAdmin,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> ScenarioTemplateRead:
    async def action() -> dict[str, Any]:
        template = await create_platform_template(
            session,
            principal=principal,
            name=request.name,
            description=request.description,
            template_type=request.template_type,
        )
        return ScenarioTemplateRead.model_validate(template).model_dump(mode="json")

    response_data = await _execute_platform_write(
        session,
        operation="scenario_templates.platform.create",
        idempotency_key=idempotency_key,
        request_data=request.model_dump(mode="json"),
        action=action,
    )
    return ScenarioTemplateRead.model_validate(response_data)


@catalog_platform_router.post(
    "/{template_id}/versions",
    response_model=ScenarioTemplateVersionRead,
    status_code=status.HTTP_201_CREATED,
    summary="Создать версию общего шаблона",
    description="Создаёт draft-версию общего шаблона; доступен только platform admin.",
)
@platform_router.post(
    "/{template_id}/versions",
    response_model=ScenarioTemplateVersionRead,
    status_code=status.HTTP_201_CREATED,
    summary="Создать версию общего шаблона",
    description="Создаёт draft-версию общего шаблона; доступен только platform admin.",
)
async def create_shared_scenario_template_version(
    template_id: UUID,
    request: ScenarioTemplateVersionCreateRequest,
    principal: PlatformAdmin,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> ScenarioTemplateVersionRead:
    async def action() -> dict[str, Any]:
        version = await create_platform_template_version(
            session,
            principal=principal,
            template_id=str(template_id),
            scenario_graph=request.scenario_graph,
            payload=request.payload,
            kind=request.kind,
        )
        return ScenarioTemplateVersionRead.model_validate(version).model_dump(mode="json")

    response_data = await _execute_platform_write(
        session,
        operation=f"scenario_templates.platform.version.create:{template_id}",
        idempotency_key=idempotency_key,
        request_data={
            "template_id": str(template_id),
            **request.model_dump(mode="json"),
        },
        action=action,
    )
    return ScenarioTemplateVersionRead.model_validate(response_data)


@catalog_platform_router.post(
    "/{template_id}/publish",
    response_model=ScenarioTemplateVersionRead,
    summary="Опубликовать версию общего шаблона",
    description="Публикует draft-версию в общем каталоге; доступен только platform admin.",
)
@platform_router.post(
    "/{template_id}/publish",
    response_model=ScenarioTemplateVersionRead,
    summary="Опубликовать версию общего шаблона",
    description="Публикует draft-версию в общем каталоге; доступен только platform admin.",
)
async def publish_shared_scenario_template_version(
    template_id: UUID,
    request: ScenarioTemplatePublishRequest,
    principal: PlatformAdmin,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> ScenarioTemplateVersionRead:
    async def action() -> dict[str, Any]:
        version = await publish_platform_template_version(
            session,
            principal=principal,
            template_id=str(template_id),
            version=request.version,
        )
        return ScenarioTemplateVersionRead.model_validate(version).model_dump(mode="json")

    response_data = await _execute_platform_write(
        session,
        operation=f"scenario_templates.platform.publish:{template_id}",
        idempotency_key=idempotency_key,
        request_data={
            "template_id": str(template_id),
            **request.model_dump(mode="json"),
        },
        action=action,
    )
    return ScenarioTemplateVersionRead.model_validate(response_data)


router.include_router(platform_router)
router.include_router(catalog_platform_router)
