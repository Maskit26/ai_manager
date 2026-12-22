from datetime import datetime
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Security
from pydantic import BaseModel
from sqlalchemy import select

from ai_seller_core.api.auth import get_current_principal
from ai_seller_core.api.dependencies import DatabaseSession
from ai_seller_core.api.v1.schemas import COMMON_ERROR_RESPONSES
from ai_seller_core.api.v1.test_chats import AgentTestChatApiError
from ai_seller_core.persistence.access_policy import (
    AccountRole,
    Principal,
    ProjectPermission,
    can_access_project,
    require_scopes,
)
from ai_seller_core.persistence.authorization_service import (
    has_assigned_dialog_access,
    require_catalog_read_access,
    require_project_access,
    require_project_belongs_to_account,
)
from ai_seller_core.persistence.membership_service import has_active_project_operator_access
from ai_seller_core.persistence.models import BackgroundJob, OutboxMessage
from ai_seller_core.prices.responses import ProductSearchRead

router = APIRouter(prefix="/operations", tags=["operations"], responses=COMMON_ERROR_RESPONSES)
OperationReader = Annotated[Principal, Security(get_current_principal)]

CATALOG_OPERATION_KINDS = frozenset(
    {
        "catalog_upload_verify",
        "catalog_upload_preview",
        "catalog_upload_cancel",
        "catalog_import_parse",
        "catalog_import_finalize",
        "catalog_sync_revision",
        "reindex_catalog",
        "catalog_search_query",
    }
)


def _operation_not_found() -> AgentTestChatApiError:
    return AgentTestChatApiError(
        status_code=404,
        code="operation_not_found",
        message="Operation not found.",
    )


OperationStatus = Literal["queued", "processing", "succeeded", "failed"]

_PUBLIC_OPERATION_STATUS = {
    "pending": "queued",
    "retrying": "queued",
    "processing": "processing",
    "completed": "succeeded",
    "dead_letter": "failed",
}


class OperationErrorRead(BaseModel):
    code: str
    message: str


class OperationStatusRead(BaseModel):
    operation_id: UUID
    status: OperationStatus
    created_at: datetime
    updated_at: datetime
    error: OperationErrorRead | None = None
    result: ProductSearchRead | None = None


@router.get(
    "/{operation_id}",
    response_model=OperationStatusRead,
    response_model_exclude_unset=True,
    summary="Получить статус асинхронной операции",
    description=(
        "Возвращает статус фоновой операции по `operation_id` (UUID). Требуется "
        "Bearer JWT: для загрузки, импорта, индексации и поиска каталога применяется "
        "доступ чтения каталога (projects:read для owner/admin), "
        "для остальных операций — scope `dialogs:read`. Владелец или администратор видит "
        "операции доступных ему проектов, оператор — только доставки из "
        "назначенных диалогов, собственные доставки завершения эскалации "
        "и операции назначенного каталога. Платный поиск оператора доступен только автору. "
        "Ответ HTTP 200 содержит `operation_id`, `status` (`queued`, "
        "`processing`, `succeeded` или `failed`), `created_at`, `updated_at` "
        "и `error` при неудаче. Для завершённого поиска result содержит проверенные карточки "
        "товаров; вектор запроса не раскрывается. Если операция отсутствует или недоступна, "
        "возвращается 404."
    ),
)
async def get_operation_status(
    operation_id: UUID,
    principal: OperationReader,
    session: DatabaseSession,
) -> OperationStatusRead:
    async with session.begin():
        job = await session.scalar(
            select(BackgroundJob).where(BackgroundJob.id == str(operation_id))
        )
        if job is None:
            raise _operation_not_found()
        if job.kind in {
            "knowledge_document_process",
            "upload_verify",
            "reindex_knowledge",
            "knowledge_document_delete",
        }:
            require_scopes(principal, {"projects:read"})
            await require_project_access(
                session, principal, job.project_id, permission=ProjectPermission.READ
            )
        elif job.kind in CATALOG_OPERATION_KINDS:
            await require_catalog_read_access(session, principal, job.project_id)
            if (
                job.kind == "catalog_search_query"
                and principal.role == AccountRole.OPERATOR
                and job.payload.get("requested_by") != principal.user_id
            ):
                raise _operation_not_found()
        else:
            require_scopes(principal, {"dialogs:read"})
        if job.kind in CATALOG_OPERATION_KINDS or job.kind in {
            "knowledge_document_process",
            "knowledge_document_delete",
            "upload_verify",
            "reindex_knowledge",
        }:
            pass
        elif can_access_project(principal.role, ProjectPermission.READ):
            await require_project_access(
                session,
                principal,
                job.project_id,
                permission=ProjectPermission.READ,
            )
        elif principal.role == AccountRole.OPERATOR:
            payload = job.payload if isinstance(job.payload, dict) else {}
            outbox_id = payload.get("outbox_id")
            if job.kind != "deliver_outbox_message" or not isinstance(outbox_id, str):
                raise _operation_not_found()
            outbox_message = await session.scalar(
                select(OutboxMessage).where(OutboxMessage.id == outbox_id)
            )
            if (
                outbox_message is None
                or outbox_message.session_id is None
                or outbox_message.project_id != job.project_id
            ):
                raise _operation_not_found()
            await require_project_belongs_to_account(
                session,
                account_id=principal.account_id,
                project_id=outbox_message.project_id,
            )
            has_dialog_access = await has_assigned_dialog_access(
                session,
                account_id=principal.account_id,
                project_id=outbox_message.project_id,
                session_id=outbox_message.session_id,
                user_id=principal.user_id,
            )
            requested_by_operator = payload.get(
                "requested_by_user_id"
            ) == principal.user_id and await has_active_project_operator_access(
                session,
                account_id=principal.account_id,
                project_id=outbox_message.project_id,
                user_id=principal.user_id,
            )
            if not has_dialog_access and not requested_by_operator:
                raise _operation_not_found()
        else:
            raise AgentTestChatApiError(
                status_code=403,
                code="forbidden",
                message="Project access denied.",
            )
        public_status = _PUBLIC_OPERATION_STATUS.get(job.status)
        if public_status is None:
            raise AgentTestChatApiError(
                status_code=500,
                code="operation_status_unavailable",
                message="Operation status is unavailable.",
            )
        error = (
            OperationErrorRead(
                code="operation_failed",
                message="The operation failed.",
            )
            if public_status == "failed"
            else None
        )
        result = None
        if job.kind == "knowledge_document_process":
            from ai_seller_core.persistence.catalog_models import KbDocument

            document = await session.scalar(
                select(KbDocument).where(
                    KbDocument.project_id == job.project_id,
                    KbDocument.operation_id == job.id,
                )
            )
            if document is None or document.status == "failed":
                public_status = "failed"
                code = (
                    document.error_code if document is not None else "knowledge_document_not_found"
                )
                error = OperationErrorRead(
                    code=code
                    if code and code.startswith("knowledge_document_")
                    else "operation_failed",
                    message="Не удалось обработать документ базы знаний.",
                )
        if job.kind == "knowledge_document_delete":
            from ai_seller_core.persistence.catalog_models import KnowledgeDocumentDeletion

            deletion = await session.scalar(
                select(KnowledgeDocumentDeletion).where(
                    KnowledgeDocumentDeletion.project_id == job.project_id,
                    KnowledgeDocumentDeletion.operation_id == job.id,
                )
            )
            if deletion is not None and deletion.status == "completed":
                public_status, error = "succeeded", None
            elif deletion is None or public_status in {"failed", "succeeded"}:
                public_status = "failed"
                error = OperationErrorRead(
                    code="knowledge_document_cleanup_failed",
                    message="Document erasure has not been confirmed.",
                )
        if job.kind == "reindex_knowledge":
            from ai_seller_core.persistence.catalog_models import KnowledgeGeneration

            generation = await session.scalar(
                select(KnowledgeGeneration).where(
                    KnowledgeGeneration.project_id == job.project_id,
                    KnowledgeGeneration.id == job.payload.get("generation_id"),
                )
            )
            if generation is not None and generation.status in {"active", "retired"}:
                public_status, error = "succeeded", None
            elif (
                generation is None
                or generation.status in {"failed", "cancelled"}
                or public_status == "succeeded"
            ):
                public_status = "failed"
                code = generation.error_code if generation is not None else None
                if generation is not None and generation.status == "cancelled":
                    code = "knowledge_indexing_cancelled"
                allowed = {
                    "knowledge_indexing_cancelled",
                    "knowledge_source_changed",
                    "knowledge_budget_exceeded",
                    "embedding_outcome_unknown",
                    "embedding_result_invalid",
                    "embedding_dimension_changed",
                    "embedding_call_failed",
                    "embedding_provider_unavailable",
                    "search_index_unavailable",
                    "embedding_model_unavailable",
                    "project_model_changed",
                    "index_completeness_mismatch",
                    "knowledge_indexing_attempts_exhausted",
                    "generation_cleanup_failed",
                    "generation_validation_failed",
                    "embedding_result_count_mismatch",
                    "knowledge_budget_confirmation_required",
                }
                error = OperationErrorRead(
                    code=code if code in allowed else "knowledge_indexing_failed",
                    message="Индексирование базы знаний не завершено.",
                )
        if job.kind == "catalog_search_query":
            from ai_seller_core.jobs.catalog_search import operation_search_result

            result = await operation_search_result(session, job)
            if result is not None and result["outcome"] == "unavailable":
                public_status = "failed"
                error = OperationErrorRead(
                    code=result["error_code"] or "search_unavailable",
                    message="Поиск недоступен. Повторите запрос позже.",
                )
            elif public_status == "failed":
                error = OperationErrorRead(code="search_unavailable", message="Поиск недоступен.")
        return OperationStatusRead(
            operation_id=UUID(job.id),
            status=public_status,
            created_at=job.created_at,
            updated_at=job.updated_at,
            error=error,
            **({"result": result} if job.kind == "catalog_search_query" else {}),
        )
