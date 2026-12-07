from datetime import datetime

from fastapi import APIRouter
from pydantic import BaseModel, ConfigDict, Field, SecretStr, field_validator
from sqlalchemy import select

from ai_seller_core.api.dependencies import DatabaseSession, ProjectManager
from ai_seller_core.api.v1.schemas import COMMON_ERROR_RESPONSES
from ai_seller_core.persistence.access_policy import ProjectPermission
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.models import Project, TenantSecret
from ai_seller_core.persistence.tenant_secret_service import (
    encode_secret_values,
    upsert_tenant_secret,
)


router = APIRouter()


class TenantSecretWriteRequest(BaseModel):
    provider: str = Field(pattern=r"^[a-z0-9][a-z0-9_-]{0,31}$")
    name: str = Field(min_length=1, max_length=200)
    values: dict[str, SecretStr] = Field(min_length=1)

    model_config = ConfigDict(extra="forbid")

    @field_validator("values")
    @classmethod
    def validate_values(cls, values: dict[str, SecretStr]) -> dict[str, SecretStr]:
        if any(not key.strip() or not value.get_secret_value() for key, value in values.items()):
            raise ValueError("Secret keys and values must not be empty")
        return values


class TenantSecretMetadata(BaseModel):
    id: str
    provider: str
    name: str
    created_at: datetime
    updated_at: datetime

    model_config = ConfigDict(extra="forbid")


class TenantSecretListResponse(BaseModel):
    items: list[TenantSecretMetadata]

    model_config = ConfigDict(extra="forbid")


@router.get(
    "/projects/{project_id}/secrets",
    response_model=TenantSecretListResponse,
    summary="Получить список секретов проекта",
    description=(
        "Возвращает метаданные секретов каналов проекта без их значений. "
        "Вход: `project_id` в пути, Bearer JWT со scope `projects:write` "
        "и правом `MANAGE`; тело не требуется. Ответ HTTP 200 содержит `items` "
        "с полями `id`, `provider`, `name`, `created_at` и `updated_at`."
    ),
    responses=COMMON_ERROR_RESPONSES,
)
async def list_tenant_secrets(
    project_id: str,
    session: DatabaseSession,
    principal: ProjectManager,
) -> TenantSecretListResponse:
    async with session.begin():
        await require_project_access(
            session,
            principal,
            project_id=project_id,
            permission=ProjectPermission.MANAGE,
            required_scopes=("projects:write",),
        )
        account_id = await session.scalar(
            select(Project.account_id).where(Project.id == project_id)
        )
        if account_id is None:
            raise LookupError("Project not found")
        secrets = (
            await session.scalars(
                select(TenantSecret)
                .where(TenantSecret.account_id == account_id)
                .order_by(TenantSecret.provider, TenantSecret.name)
            )
        ).all()
        return TenantSecretListResponse(
            items=[
                TenantSecretMetadata(
                    id=secret.id,
                    provider=secret.provider,
                    name=secret.name,
                    created_at=secret.created_at,
                    updated_at=secret.updated_at,
                )
                for secret in secrets
            ]
        )


@router.put(
    "/projects/{project_id}/secrets",
    response_model=TenantSecretMetadata,
    summary="Создать или обновить секрет проекта",
    description=(
        "Создаёт или обновляет зашифрованный секрет канала проекта. Вход: "
        "`project_id` в пути, Bearer JWT со scope `projects:write` и правом "
        "`MANAGE`, JSON с `provider`, `name` и непустым объектом `values`. "
        "Возвращает HTTP 200 только с метаданными секрета (`id`, `provider`, "
        "`name`, `created_at`, `updated_at`); значения секрета не возвращаются."
    ),
    responses=COMMON_ERROR_RESPONSES,
)
async def upsert_tenant_secret_endpoint(
    project_id: str,
    body: TenantSecretWriteRequest,
    session: DatabaseSession,
    principal: ProjectManager,
) -> TenantSecretMetadata:
    async with session.begin():
        await require_project_access(
            session,
            principal,
            project_id=project_id,
            permission=ProjectPermission.MANAGE,
            required_scopes=("projects:write",),
        )
        account_id = await session.scalar(
            select(Project.account_id).where(Project.id == project_id)
        )
        if account_id is None:
            raise LookupError("Project not found")
        values = {
            key: value.get_secret_value() for key, value in body.values.items()
        }
        secret = await upsert_tenant_secret(
            session,
            account_id=account_id,
            provider=body.provider,
            name=body.name,
            value=encode_secret_values(values),
            value_format="json",
        )
        return TenantSecretMetadata(
            id=secret.id,
            provider=secret.provider,
            name=secret.name,
            created_at=secret.created_at,
            updated_at=secret.updated_at,
        )
