import re
from collections.abc import Awaitable, Callable
from copy import deepcopy
from typing import Any
from uuid import UUID

from fastapi import APIRouter, Header, Response, status

from ai_seller_core.api.dependencies import (
    AgentReader,
    AgentWriter,
    DatabaseSession,
    IdempotencyKey,
)
from ai_seller_core.api.v1.schemas import (
    COMMON_ERROR_RESPONSES,
    AgentDraftUpdateRequest,
    AgentDraftValidateRequest,
    AgentDraftValidateResponse,
    AgentEditorSchemaRead,
    AgentReleaseRead,
    AgentRollbackRequest,
    AgentStateRead,
)
from ai_seller_core.persistence.agent_releases import (
    AgentDraftPreconditionError,
    create_agent,
    get_agent_release,
    get_agent_state,
    publish_agent_release,
    rollback_agent_release,
    save_agent_draft,
    validate_agent_draft_config,
)
from ai_seller_core.persistence.idempotency_service import execute_idempotently
from ai_seller_core.persistence.models import Agent, AgentDraft, AgentRelease
from ai_seller_core.scenarios.config import ResponseSettings
from ai_seller_core.scenarios.editor_schema import build_editor_schema

router = APIRouter(
    prefix="/projects/{project_id}/agent",
    tags=["agents"],
    responses=COMMON_ERROR_RESPONSES,
)


def _state_response(agent: Agent, draft: AgentDraft) -> dict[str, Any]:
    draft_config = deepcopy(draft.config)
    if "response_settings" in draft_config:
        draft_config["response_settings"] = ResponseSettings.model_validate(
            draft_config["response_settings"] or {}
        ).model_dump(exclude_none=True)
    return AgentStateRead(
        id=agent.id,
        project_id=agent.project_id,
        status=agent.status,
        active_release_id=agent.active_release_id,
        draft_revision=draft.revision,
        draft_config=draft_config,
        draft_layout=draft.layout,
    ).model_dump(mode="json")


def _parse_draft_if_match(value: str | None) -> int:
    if value is None:
        raise AgentDraftPreconditionError("If-Match header is required")
    match = re.fullmatch(r'"([1-9][0-9]*)"', value)
    if match is None:
        raise AgentDraftPreconditionError(
            'If-Match must be a quoted positive revision, for example "1"'
        )
    return int(match.group(1))


def _set_draft_etag(response: Response, revision: int) -> None:
    response.headers["ETag"] = f'"{revision}"'


def _release_response(release: AgentRelease) -> dict[str, Any]:
    return AgentReleaseRead(
        id=release.id,
        project_id=release.project_id,
        agent_id=release.agent_id,
        version=release.version,
        snapshot=release.snapshot,
        created_at=release.created_at,
    ).model_dump(mode="json")


async def _execute_agent_write(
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


@router.get(
    "/editor-schema",
    response_model=AgentEditorSchemaRead,
    summary="Получить схему редактора сценариев",
    description=(
        "Возвращает machine-readable schema для React Flow и visual editor: "
        "поля сценария, допустимые типы узлов, JSON Schema полей, controls, правила edges, "
        "layout v2 с пространствами по scenario ID и миграцию legacy layout v1."
    ),
)
async def get_agent_editor_schema(
    project_id: UUID,
    principal: AgentReader,
    session: DatabaseSession,
) -> AgentEditorSchemaRead:
    async with session.begin():
        await get_agent_state(
            session,
            principal=principal,
            project_id=str(project_id),
        )
    return AgentEditorSchemaRead.model_validate(build_editor_schema())


@router.get(
    "",
    response_model=AgentStateRead,
    summary="Получить агента проекта и текущий черновик",
    description=(
        "Возвращает агента проекта и черновик его конфигурации. "
        "Вход: `project_id` (UUID) в пути и Bearer JWT; тело не требуется. "
        "Ответ: `id`, `project_id`, `status`, `active_release_id`, `draft_config` "
        "и отдельный `draft_layout`. В `draft_config.scenario_graph` используется "
        "JSON v1 с группами и сценариями; layout не входит в конфигурацию релиза."
    ),
)
async def get_project_agent(
    project_id: UUID,
    principal: AgentReader,
    session: DatabaseSession,
    response: Response,
) -> AgentStateRead:
    async with session.begin():
        agent, draft = await get_agent_state(
            session,
            principal=principal,
            project_id=str(project_id),
        )
    _set_draft_etag(response, draft.revision)
    return AgentStateRead.model_validate(_state_response(agent, draft))


@router.get(
    "/releases/{release_id}",
    response_model=AgentReleaseRead,
    summary="Получить snapshot опубликованного релиза агента",
    description="Чтение неизменяемого snapshot релиза, принадлежащего этому проекту.",
    responses=COMMON_ERROR_RESPONSES,
)
async def get_project_agent_release(
    project_id: UUID,
    release_id: UUID,
    principal: AgentReader,
    session: DatabaseSession,
) -> AgentReleaseRead:
    async with session.begin():
        release = await get_agent_release(
            session,
            principal=principal,
            project_id=str(project_id),
            release_id=str(release_id),
        )
    return AgentReleaseRead(
        id=release.id,
        project_id=release.project_id,
        agent_id=release.agent_id,
        version=release.version,
        snapshot=release.snapshot,
        created_at=release.created_at,
    )


@router.post(
    "",
    response_model=AgentStateRead,
    status_code=status.HTTP_201_CREATED,
    summary="Создать агента проекта",
    description=(
        "Создаёт агента для проекта. Вход: `project_id` (UUID) в пути, Bearer JWT "
        "и заголовок `Idempotency-Key`; тело не требуется. "
        "Ответ 201: `id`, `project_id`, `status`, `active_release_id` и начальный `draft_config`."
    ),
)
async def create_project_agent(
    project_id: UUID,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> AgentStateRead:
    async def action() -> dict[str, Any]:
        agent = await create_agent(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        _, draft = await get_agent_state(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        return _state_response(agent, draft)

    response_data = await _execute_agent_write(
        session,
        principal=principal,
        operation=f"agents.create:{project_id}",
        idempotency_key=idempotency_key,
        request_data={"project_id": str(project_id)},
        action=action,
    )
    return AgentStateRead.model_validate(response_data)


@router.patch(
    "/draft",
    response_model=AgentStateRead,
    summary="Сохранить черновик агента",
    description=(
        "Сохраняет черновик конфигурации агента без публикации релиза. "
        "Вход: `project_id` (UUID) в пути, полный JSON-объект `config` (заменяет "
        "конфигурацию целиком, не сливается по полям) и необязательный `layout` редактора, "
        "Bearer JWT "
        "и заголовок `Idempotency-Key`. Ответ: `id`, `project_id`, `status`, "
        "`active_release_id`, сохранённые `draft_config` и `draft_layout`. "
        "Группы и сценарии редактируются внутри `config.scenario_graph`; отдельных "
        "CRUD-эндпоинтов для групп нет. При переименовании группы сохраняйте `id`; "
        "при смене ID обновите ссылки `scenario.group_id` в том же config. "
        "Удаление группы ссылающейся на неё сценариями будет отклонено. "
        "Пример JSON v1 приведён в схеме запроса."
    ),
)
async def update_agent_draft(
    project_id: UUID,
    body: AgentDraftUpdateRequest,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    response: Response,
    if_match: str | None = Header(default=None, alias="If-Match"),
) -> AgentStateRead:
    expected_revision = _parse_draft_if_match(if_match)

    async def action() -> dict[str, Any]:
        await save_agent_draft(
            session,
            principal=principal,
            project_id=str(project_id),
            config=body.config,
            expected_revision=expected_revision,
            layout=body.layout,
        )
        agent, draft = await get_agent_state(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        return _state_response(agent, draft)

    response_data = await _execute_agent_write(
        session,
        principal=principal,
        operation=f"agents.draft.update:{project_id}",
        idempotency_key=idempotency_key,
        request_data={
            "project_id": str(project_id),
            "if_match": if_match,
            **body.model_dump(mode="json"),
        },
        action=action,
    )
    _set_draft_etag(response, response_data["draft_revision"])
    return AgentStateRead.model_validate(response_data)


@router.post(
    "/draft/validate",
    response_model=AgentDraftValidateResponse,
    summary="Проверить конфигурацию черновика агента",
    description=(
        "Проверяет переданный полный JSON-объект `config` без его сохранения и публикации. "
        "Требуются Bearer JWT, право `agents:write`, доступ к проекту и entitlement "
        '`configuration`. При успехе возвращает `{"valid": true}`; ошибки '
        "конфигурации возвращаются с HTTP 422, кодом `invalid_agent_config` и "
        "`error.details` с путями к полям или узлам. Idempotency-Key не требуется."
    ),
)
async def validate_agent_draft(
    project_id: UUID,
    body: AgentDraftValidateRequest,
    principal: AgentWriter,
    session: DatabaseSession,
) -> AgentDraftValidateResponse:
    async with session.begin():
        warnings = await validate_agent_draft_config(
            session,
            principal=principal,
            project_id=str(project_id),
            config=body.config,
        )
    return AgentDraftValidateResponse(valid=True, warnings=warnings or [])


@router.post(
    "/publish",
    response_model=AgentReleaseRead,
    status_code=status.HTTP_201_CREATED,
    summary="Опубликовать текущий черновик агента",
    description=(
        "Публикует текущий черновик как новый активный релиз агента. "
        "Вход: `project_id` (UUID) в пути, Bearer JWT и заголовок "
        "`Idempotency-Key`; тело не требуется. "
        "Ответ 201: `id` релиза, `project_id`, `agent_id`, `version`, неизменяемый "
        "`snapshot` и `created_at`. Новые диалоги используют активный релиз; "
        "каждое новое входящее сообщение в существующей сессии использует текущий "
        "активный релиз на момент обработки."
    ),
)
async def publish_project_agent(
    project_id: UUID,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> AgentReleaseRead:
    async def action() -> dict[str, Any]:
        release = await publish_agent_release(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        return _release_response(release)

    response_data = await _execute_agent_write(
        session,
        principal=principal,
        operation=f"agents.publish:{project_id}",
        idempotency_key=idempotency_key,
        request_data={"project_id": str(project_id)},
        action=action,
    )
    return AgentReleaseRead.model_validate(response_data)


@router.post(
    "/rollback",
    response_model=AgentStateRead,
    summary="Откатить агента к опубликованному релизу",
    description=(
        "Переключает агента на ранее опубликованный релиз. "
        "Вход: `project_id` (UUID) в пути, JSON `release_id` (UUID), Bearer JWT "
        "и заголовок `Idempotency-Key`. Ответ: `id`, `project_id`, `status`, "
        "новый `active_release_id` и `draft_config`."
    ),
)
async def rollback_project_agent(
    project_id: UUID,
    body: AgentRollbackRequest,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> AgentStateRead:
    async def action() -> dict[str, Any]:
        await rollback_agent_release(
            session,
            principal=principal,
            project_id=str(project_id),
            release_id=str(body.release_id),
        )
        agent, draft = await get_agent_state(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        return _state_response(agent, draft)

    response_data = await _execute_agent_write(
        session,
        principal=principal,
        operation=f"agents.rollback:{project_id}",
        idempotency_key=idempotency_key,
        request_data={
            "project_id": str(project_id),
            **body.model_dump(mode="json"),
        },
        action=action,
    )
    return AgentStateRead.model_validate(response_data)
