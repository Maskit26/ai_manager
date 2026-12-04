from datetime import datetime
from typing import Literal
from uuid import UUID

from fastapi import APIRouter
from pydantic import BaseModel
from sqlalchemy import select

from ai_seller_core.api.dependencies import AgentReader, DatabaseSession
from ai_seller_core.api.v1.schemas import COMMON_ERROR_RESPONSES
from ai_seller_core.api.v1.test_chats import AgentTestChatApiError
from ai_seller_core.persistence.access_policy import ProjectPermission
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.models import BackgroundJob

router = APIRouter(prefix="/operations", tags=["operations"], responses=COMMON_ERROR_RESPONSES)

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


@router.get(
    "/{operation_id}",
    response_model=OperationStatusRead,
    summary="Get the status of an asynchronous operation",
)
async def get_operation_status(
    operation_id: UUID,
    principal: AgentReader,
    session: DatabaseSession,
) -> OperationStatusRead:
    async with session.begin():
        job = await session.scalar(
            select(BackgroundJob).where(BackgroundJob.id == str(operation_id))
        )
        if job is None:
            raise AgentTestChatApiError(
                status_code=404,
                code="operation_not_found",
                message="Operation not found.",
            )
        await require_project_access(
            session,
            principal,
            job.project_id,
            permission=ProjectPermission.READ,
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
        return OperationStatusRead(
            operation_id=UUID(job.id),
            status=public_status,
            created_at=job.created_at,
            updated_at=job.updated_at,
            error=error,
        )
