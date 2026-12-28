from collections.abc import Awaitable, Callable
from typing import Annotated, Any
from uuid import UUID

from fastapi import APIRouter, Header, Query, Response, status

from ai_seller_core.api.dependencies import (
    DatabaseSession,
    IdempotencyKey,
    ProjectManager,
    ProjectReader,
    parse_customer_collection_revision,
    require_customer_context_idempotency_key,
)
from ai_seller_core.api.v1.schemas import (
    COMMON_ERROR_RESPONSES,
    CollectionSettingsRead,
    ProjectCreateRequest,
    ProjectDeletionRead,
    ProjectListQuery,
    ProjectListResponse,
    ProjectRead,
    ProjectUpdateRequest,
)
from ai_seller_core.dialog.settings import (
    CollectionSettingsPatch,
    StoredCollectionSettings,
)
from ai_seller_core.persistence.access_policy import ProjectPermission
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.customer_service import (
    collection_settings,
    update_collection_settings,
)
from ai_seller_core.persistence.idempotency_service import execute_idempotently
from ai_seller_core.persistence.models import Project, ProjectDeletionRequest
from ai_seller_core.persistence.project_service import (
    archive_account_project,
    get_account_project,
    list_account_projects,
    restore_account_project,
)
from ai_seller_core.persistence.project_service import (
    create_project as create_project_record,
)
from ai_seller_core.persistence.project_service import (
    update_project as update_project_record,
)

router = APIRouter(
    prefix="/projects",
    tags=["projects"],
    responses=COMMON_ERROR_RESPONSES,
)

IdempotentAction = Callable[[], Awaitable[dict[str, Any]]]


async def _execute_project_write(
    session: DatabaseSession,
    *,
    principal: ProjectManager,
    idempotency_key: str,
    operation: str,
    request_data: dict[str, Any],
    action: IdempotentAction,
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


def _project_response(project: Project) -> dict[str, Any]:
    return ProjectRead.model_validate(project).model_dump(mode="json", exclude_none=True)


def _deletion_response(request: ProjectDeletionRequest) -> dict[str, Any]:
    return ProjectDeletionRead(
        project_id=request.project_id,
        project_status="archived",
        deletion_status=request.status,
        previous_status=request.previous_status,
        requested_at=request.requested_at,
    ).model_dump(mode="json")


@router.get(
    "",
    response_model=ProjectListResponse,
    response_model_exclude_none=True,
    summary="Получить список проектов текущего аккаунта",
    description=(
        "Возвращает проекты текущего аккаунта. Вход: необязательный query-параметр `status`; "
        "аккаунт определяется по Bearer JWT, тело запроса не требуется. "
        "Ответ: `items` с `id`, `locale`, `timezone` и `status` проектов."
    ),
)
async def list_projects(
    principal: ProjectReader,
    session: DatabaseSession,
    filters: Annotated[ProjectListQuery, Query()],
) -> ProjectListResponse:
    async with session.begin():
        projects = await list_account_projects(
            session,
            principal=principal,
            status=filters.status,
        )
    return ProjectListResponse(items=[ProjectRead.model_validate(project) for project in projects])


@router.get(
    "/{project_id}",
    response_model=ProjectRead,
    response_model_exclude_none=True,
    summary="Получить проект",
    description=(
        "Возвращает проект текущего аккаунта. Вход: `project_id` (UUID) в пути и Bearer JWT; "
        "тело и query-параметры не нужны. Ответ: `id`, `locale`, `timezone` и `status` проекта."
    ),
)
async def get_project(
    project_id: UUID,
    principal: ProjectReader,
    session: DatabaseSession,
) -> ProjectRead:
    async with session.begin():
        project = await get_account_project(
            session,
            principal=principal,
            project_id=str(project_id),
        )
    return ProjectRead.model_validate(project)


@router.post(
    "",
    response_model=ProjectRead,
    response_model_exclude_none=True,
    status_code=status.HTTP_201_CREATED,
    summary="Создать проект",
    description=(
        "Создаёт проект в текущем аккаунте. Вход: JSON `locale` и `timezone`, "
        "заголовок `Idempotency-Key` и Bearer JWT; `account_id` берётся из токена. "
        "Ответ 201: `id`, `locale`, `timezone` и `status` созданного проекта."
    ),
)
async def create_project(
    body: ProjectCreateRequest,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> ProjectRead:
    async def action() -> dict[str, Any]:
        create_kwargs: dict[str, Any] = {
            "principal": principal,
            "locale": body.locale,
            "timezone": body.timezone,
        }
        if body.currency is not None:
            create_kwargs["currency"] = body.currency
        project = await create_project_record(session, **create_kwargs)
        return _project_response(project)

    response_data = await _execute_project_write(
        session,
        principal=principal,
        idempotency_key=idempotency_key,
        operation="projects.create",
        request_data=body.model_dump(mode="json"),
        action=action,
    )
    return ProjectRead.model_validate(response_data)


@router.patch(
    "/{project_id}",
    response_model=ProjectRead,
    response_model_exclude_none=True,
    summary="Обновить проект",
    description=(
        "Обновляет настройки проекта. Вход: `project_id` (UUID) в пути, "
        "JSON с одним или обоими полями "
        "`locale` и `timezone`, заголовок `Idempotency-Key` и Bearer JWT. "
        "Ответ: `id`, актуальные `locale`, `timezone` и `status` проекта."
    ),
)
async def update_project(
    project_id: UUID,
    body: ProjectUpdateRequest,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> ProjectRead:
    async def action() -> dict[str, Any]:
        update_kwargs: dict[str, Any] = {
            "principal": principal,
            "project_id": str(project_id),
            "locale": body.locale,
            "timezone": body.timezone,
        }
        if body.currency is not None:
            update_kwargs["currency"] = body.currency
        project = await update_project_record(session, **update_kwargs)
        return _project_response(project)

    response_data = await _execute_project_write(
        session,
        principal=principal,
        idempotency_key=idempotency_key,
        operation=f"projects.update:{project_id}",
        request_data={
            "project_id": str(project_id),
            **body.model_dump(mode="json", exclude_unset=True),
        },
        action=action,
    )
    return ProjectRead.model_validate(response_data)


async def _archive_project_request(
    project_id: UUID,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: str,
    *,
    operation: str,
) -> ProjectDeletionRead:
    async def action() -> dict[str, Any]:
        request = await archive_account_project(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        return _deletion_response(request)

    response_data = await _execute_project_write(
        session,
        principal=principal,
        idempotency_key=idempotency_key,
        operation=operation,
        request_data={"project_id": str(project_id)},
        action=action,
    )
    return ProjectDeletionRead.model_validate(response_data)


@router.post(
    "/{project_id}/archive",
    response_model=ProjectDeletionRead,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Архивировать проект",
    description=(
        "Архивирует проект и создаёт запрос на отложенное удаление; "
        "данные не удаляются немедленно. "
        "Вход: `project_id` (UUID) в пути и заголовок `Idempotency-Key`; тело не требуется. "
        "Ответ 202: `project_id`, `project_status`, `deletion_status`, "
        "`previous_status` и `requested_at`."
    ),
)
async def archive_project(
    project_id: UUID,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> ProjectDeletionRead:
    return await _archive_project_request(
        project_id,
        principal,
        session,
        idempotency_key,
        operation=f"projects.archive:{project_id}",
    )


@router.delete(
    "/{project_id}",
    response_model=ProjectDeletionRead,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Запросить удаление проекта",
    description=(
        "Создаёт запрос на отложенное удаление проекта; "
        "данные не удаляются этим запросом немедленно. "
        "Вход: `project_id` (UUID) в пути и заголовок `Idempotency-Key`; тело не требуется. "
        "Ответ 202: `project_id`, `project_status`, `deletion_status`, "
        "`previous_status` и `requested_at`."
    ),
)
async def delete_project(
    project_id: UUID,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> ProjectDeletionRead:
    return await _archive_project_request(
        project_id,
        principal,
        session,
        idempotency_key,
        operation=f"projects.delete:{project_id}",
    )


@router.post(
    "/{project_id}/restore",
    response_model=ProjectRead,
    summary="Восстановить архивированный проект",
    description=(
        "Восстанавливает архивированный проект, если удаление ещё не завершено. "
        "Вход: `project_id` (UUID) в пути и заголовок `Idempotency-Key`; тело не требуется. "
        "Ответ: `id`, `locale`, `timezone` и актуальный `status` проекта."
    ),
)
async def restore_project(
    project_id: UUID,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> ProjectRead:
    async def action() -> dict[str, Any]:
        project = await restore_account_project(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        return _project_response(project)

    response_data = await _execute_project_write(
        session,
        principal=principal,
        idempotency_key=idempotency_key,
        operation=f"projects.restore:{project_id}",
        request_data={"project_id": str(project_id)},
        action=action,
    )
    return ProjectRead.model_validate(response_data)


def _customer_collection_settings_read(settings: StoredCollectionSettings) -> dict[str, object]:
    return {
        "configured": settings.configured,
        "revision": settings.revision,
        "schema_version": settings.schema_version,
        "phone_default_region": settings.phone_default_region,
        "consent": (
            {
                "version": settings.consent_version,
                "text": settings.consent_text,
                "format": "plain_text",
            }
            if settings.configured
            else None
        ),
    }


@router.get(
    "/{project_id}/customer-collection-settings",
    response_model=CollectionSettingsRead,
)
async def get_collection_settings(
    project_id: UUID,
    response: Response,
    principal: ProjectReader,
    session: DatabaseSession,
) -> dict[str, object]:
    async with session.begin():
        project = await require_project_access(
            session, principal, str(project_id), permission=ProjectPermission.MANAGE
        )
        settings = await collection_settings(session, project)
    response.headers.update({"ETag": f'"{settings.revision}"', "Cache-Control": "no-store"})
    return _customer_collection_settings_read(settings)


@router.patch(
    "/{project_id}/customer-collection-settings",
    response_model=CollectionSettingsRead,
)
async def patch_collection_settings(
    project_id: UUID,
    body: CollectionSettingsPatch,
    response: Response,
    principal: ProjectManager,
    session: DatabaseSession,
    if_match: str | None = Header(default=None, alias="If-Match"),
    key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, object]:
    async with session.begin():
        project = await require_project_access(
            session, principal, str(project_id), permission=ProjectPermission.MANAGE
        )
        expected = parse_customer_collection_revision(if_match)
        idempotency_key = require_customer_context_idempotency_key(key)

        async def update() -> dict[str, object]:
            settings = await update_collection_settings(
                session,
                project=project,
                actor_id=principal.user_id,
                patch=body,
                expected_revision=expected,
            )
            return _customer_collection_settings_read(settings)

        result, _ = await execute_idempotently(
            session,
            scope=f"account:{principal.account_id}",
            operation=f"project.customer_collection_settings.update:{project_id}",
            key=idempotency_key,
            # A syntactically valid old ETag must not prevent an exact body replay.
            request_data={"project_id": str(project_id), **body.model_dump(exclude_unset=True)},
            action=update,
        )
    response.headers.update({"ETag": f'"{result["revision"]}"', "Cache-Control": "no-store"})
    return result
