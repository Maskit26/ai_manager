from __future__ import annotations

import re
from datetime import datetime
from uuid import UUID

from fastapi import APIRouter, Header, Response
from pydantic import BaseModel, ConfigDict, Field
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.api.dependencies import (
    DatabaseSession,
    IdempotencyKey,
    ProjectManager,
    ProjectReader,
)
from ai_seller_core.dialog.settings import DialogSettingsV1
from ai_seller_core.persistence.access_policy import Principal, ProjectPermission
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.dialog_settings_service import (
    DialogSettingsPreconditionError,
    get_active_dialog_settings,
    update_dialog_settings,
)
from ai_seller_core.persistence.idempotency_service import execute_idempotently
from ai_seller_core.persistence.models import ProjectDialogSettings

router = APIRouter(tags=["projects"])


class DialogSettingsUpdate(BaseModel):
    model_config = ConfigDict(extra="forbid")
    settings: DialogSettingsV1


class DialogSettingsRead(BaseModel):
    model_config = ConfigDict(extra="forbid")
    project_id: UUID
    revision: int = Field(ge=1)
    settings: DialogSettingsV1
    updated_at: datetime


def _read_model(record: ProjectDialogSettings) -> DialogSettingsRead:
    return DialogSettingsRead(
        project_id=record.project_id,
        revision=record.revision,
        settings=record.settings,
        updated_at=record.created_at,
    )


def _response_data(record: ProjectDialogSettings) -> dict[str, object]:
    return {
        "project_id": record.project_id,
        "revision": record.revision,
        "settings": record.settings,
        "updated_at": record.created_at.isoformat(),
    }


def _parse_if_match(value: str | None) -> int:
    if value is None:
        raise DialogSettingsPreconditionError("If-Match header is required")
    match = re.fullmatch(r'"([1-9][0-9]*)"', value.strip())
    if match is None:
        raise DialogSettingsPreconditionError('If-Match must be a quoted revision, for example "1"')
    return int(match.group(1))


@router.get(
    "/projects/{project_id}/dialog-settings",
    response_model=DialogSettingsRead,
    summary="Получить настройки диалога проекта",
    description=(
        "Возвращает сохранённые поведенческие настройки диалога и текущую revision. "
        "Заголовок ETag содержит revision для последующего условного обновления."
    ),
)
async def get_dialog_settings(
    project_id: UUID,
    response: Response,
    principal: ProjectReader,
    session: DatabaseSession,
) -> DialogSettingsRead:
    async with session.begin():
        await require_project_access(
            session,
            principal,
            str(project_id),
            permission=ProjectPermission.READ,
        )
        record = await get_active_dialog_settings(
            session,
            project_id=str(project_id),
        )
    response.headers["ETag"] = f'"{record.revision}"'
    return _read_model(record)


@router.patch(
    "/projects/{project_id}/dialog-settings",
    response_model=DialogSettingsRead,
    summary="Обновить настройки диалога проекта",
    description=(
        "Сохраняет поведенческие настройки диалога. Требует If-Match с актуальной "
        "revision и Idempotency-Key; при устаревшей revision возвращает конфликт."
    ),
)
async def patch_dialog_settings(
    project_id: UUID,
    body: DialogSettingsUpdate,
    response: Response,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
) -> DialogSettingsRead:
    expected_revision = _parse_if_match(if_match)
    normalized_settings = body.settings.model_dump(mode="json")

    async with session.begin():
        response_data, _ = await execute_idempotently(
            session,
            scope=f"account:{principal.account_id}",
            operation=f"project.dialog_settings.update:{project_id}",
            key=idempotency_key,
            request_data={
                "project_id": str(project_id),
                "if_match": if_match,
                "settings": normalized_settings,
            },
            action=lambda: _update_response(
                session,
                principal=principal,
                project_id=str(project_id),
                expected_revision=expected_revision,
                settings=normalized_settings,
            ),
        )

    read_model = DialogSettingsRead.model_validate(response_data)
    response.headers["ETag"] = f'"{read_model.revision}"'
    return read_model


async def _update_response(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    expected_revision: int,
    settings: dict[str, object],
) -> dict[str, object]:
    record = await update_dialog_settings(
        session,
        principal=principal,
        project_id=project_id,
        expected_revision=expected_revision,
        settings=settings,
    )
    return _response_data(record)
