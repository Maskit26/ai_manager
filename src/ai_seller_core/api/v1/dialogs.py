import base64
import binascii
import hashlib
import json
from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import uuid4

from fastapi import APIRouter, HTTPException, Query, status
from sqlalchemy import and_, func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.api.dependencies import (
    DatabaseSession,
    DialogReader,
    DialogWriter,
    IdempotencyKey,
)
from ai_seller_core.api.v1.schemas import (
    COMMON_ERROR_RESPONSES,
    DialogEscalationFinishResponse,
    DialogIngressAccepted,
    DialogIngressRequest,
    DialogListResponse,
    DialogMessagePageResponse,
    DialogRead,
    DialogReadCursorRequest,
    DialogReadCursorResponse,
    DialogTextRequest,
    DialogWriteAccepted,
    EscalationClaimed,
    EscalationListResponse,
    EscalationRead,
)
from ai_seller_core.dialog.session_service import MessageInput, OutboundIntent, commit_turn
from ai_seller_core.jobs.inbox import ingest_channel_event
from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence.access_policy import (
    AccountRole,
    AuthorizationError,
    Principal,
    ProjectPermission,
    can_access_project,
    require_scopes,
)
from ai_seller_core.persistence.application_models import Escalation
from ai_seller_core.persistence.authorization_service import (
    require_dialog_access,
    require_project_access,
    require_project_belongs_to_account,
)
from ai_seller_core.persistence.escalation_service import ESCALATION_CLOSING_TEXT
from ai_seller_core.persistence.idempotency_service import execute_idempotently
from ai_seller_core.persistence.membership_service import (
    accept_escalation_offer,
    claim_open_escalation,
    has_active_project_operator_access,
    resolve_open_escalation,
)
from ai_seller_core.persistence.models import (
    AccountMembership,
    BackgroundJob,
    Channel,
    ChatMessage,
    DialogOperatorAssignment,
    DialogOperatorReadCursor,
    DialogSession,
    Project,
    ProjectOperator,
)
from ai_seller_core.persistence.session_lease import acquire_session_lease

router = APIRouter(tags=["dialogs"], responses=COMMON_ERROR_RESPONSES)


def _encode_cursor(timestamp: datetime, resource_id: str) -> str:
    value = json.dumps(
        {"timestamp": timestamp.isoformat(), "id": resource_id},
        separators=(",", ":"),
    ).encode("utf-8")
    return base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")


def _decode_cursor(cursor: str) -> tuple[datetime, str]:
    try:
        encoded = cursor + "=" * (-len(cursor) % 4)
        value = json.loads(base64.urlsafe_b64decode(encoded).decode("utf-8"))
        if not isinstance(value, dict) or set(value) != {"timestamp", "id"}:
            raise ValueError("Invalid cursor fields")
        timestamp = datetime.fromisoformat(value["timestamp"])
        resource_id = value["id"]
        if timestamp.tzinfo is None or not isinstance(resource_id, str) or not resource_id:
            raise ValueError("Invalid cursor values")
        return timestamp, resource_id
    except (
        binascii.Error,
        UnicodeDecodeError,
        json.JSONDecodeError,
        TypeError,
        ValueError,
    ) as error:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_CONTENT,
            detail="Invalid pagination cursor",
        ) from error


async def _get_dialog(
    session: DatabaseSession,
    *,
    principal: DialogReader | DialogWriter,
    dialog_id: str,
    required_scope: str,
    allow_project_members: bool = False,
) -> DialogSession:
    project_id = await session.scalar(
        select(DialogSession.project_id).where(DialogSession.id == dialog_id)
    )
    if project_id is None:
        raise LookupError(f"Dialog {dialog_id!r} does not exist")
    return await require_dialog_access(
        session,
        principal,
        project_id=project_id,
        session_id=dialog_id,
        required_scopes=(required_scope,),
        allow_project_members=allow_project_members,
    )


def _operator_dialog_ids(project_id: str, principal: DialogReader):
    return (
        select(DialogOperatorAssignment.session_id)
        .join(
            AccountMembership,
            and_(
                AccountMembership.id == DialogOperatorAssignment.membership_id,
                AccountMembership.account_id == DialogOperatorAssignment.account_id,
            ),
        )
        .join(
            ProjectOperator,
            and_(
                ProjectOperator.membership_id == AccountMembership.id,
                ProjectOperator.project_id == DialogOperatorAssignment.project_id,
                ProjectOperator.account_id == DialogOperatorAssignment.account_id,
            ),
        )
        .where(
            DialogOperatorAssignment.project_id == project_id,
            DialogOperatorAssignment.account_id == principal.account_id,
            AccountMembership.user_id == principal.user_id,
            AccountMembership.role == AccountRole.OPERATOR.value,
            AccountMembership.status == "active",
            ProjectOperator.status == "active",
        )
    )


@router.get(
    "/projects/{project_id}/dialogs",
    response_model=DialogListResponse,
    responses=COMMON_ERROR_RESPONSES,
    description=(
        "Возвращает диалоги проекта с курсорной пагинацией. "
        "Вход: `project_id` в пути, query-параметры `state` (`active`/`closed`), "
        "`limit` (1–100, по умолчанию 50) "
        "и необязательный `cursor`, а также Bearer JWT. "
        "Ответ: `items` с идентификаторами диалога, проекта, канала, клиента и релиза, "
        "состоянием и датами; "
        "`next_cursor` для следующей страницы."
    ),
)
async def list_project_dialogs(
    project_id: str,
    session: DatabaseSession,
    principal: DialogReader,
    state_filter: Annotated[Literal["active", "closed"] | None, Query(alias="state")] = None,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    cursor: Annotated[str | None, Query(max_length=1024)] = None,
) -> DialogListResponse:
    require_scopes(principal, ("dialogs:read",))
    await require_project_belongs_to_account(
        session,
        account_id=principal.account_id,
        project_id=project_id,
    )

    statement = select(DialogSession).where(DialogSession.project_id == project_id)
    if state_filter is not None:
        statement = statement.where(DialogSession.state == state_filter)
    if can_access_project(principal.role, ProjectPermission.READ):
        pass
    elif principal.role == AccountRole.OPERATOR:
        statement = statement.where(
            DialogSession.id.in_(_operator_dialog_ids(project_id, principal))
        )
    else:
        raise AuthorizationError("Principal is not authorized to list project dialogs")

    if cursor is not None:
        cursor_created_at, cursor_id = _decode_cursor(cursor)
        statement = statement.where(
            or_(
                DialogSession.last_activity_at < cursor_created_at,
                and_(
                    DialogSession.last_activity_at == cursor_created_at,
                    DialogSession.id < cursor_id,
                ),
            )
        )
    dialogs = (
        await session.scalars(
            statement.order_by(
                DialogSession.last_activity_at.desc(),
                DialogSession.id.desc(),
            ).limit(limit + 1)
        )
    ).all()
    has_more = len(dialogs) > limit
    page = dialogs[:limit]
    next_cursor = _encode_cursor(page[-1].last_activity_at, page[-1].id) if has_more else None
    return DialogListResponse(items=page, next_cursor=next_cursor)


@router.get(
    "/dialogs/{dialog_id}",
    response_model=DialogRead,
    responses=COMMON_ERROR_RESPONSES,
    description=(
        "Возвращает один диалог, доступный текущему пользователю. "
        "Вход: `dialog_id` в пути и Bearer JWT; тело и query-параметры не нужны. "
        "Ответ: идентификаторы диалога, проекта, канала, клиента и релиза, `state`, "
        "`last_activity_at`, "
        "`created_at` и `updated_at`."
    ),
)
async def get_dialog(
    dialog_id: str,
    session: DatabaseSession,
    principal: DialogReader,
) -> DialogRead:
    dialog = await _get_dialog(
        session,
        principal=principal,
        dialog_id=dialog_id,
        required_scope="dialogs:read",
    )
    return DialogRead.model_validate(dialog)


@router.get(
    "/dialogs/{dialog_id}/messages",
    response_model=DialogMessagePageResponse,
    responses=COMMON_ERROR_RESPONSES,
    description=(
        "Возвращает страницу истории сообщений диалога. "
        "Вход: `dialog_id` в пути, query-параметры `limit` (1–100, по умолчанию 50) "
        "и необязательный `cursor`, "
        "а также Bearer JWT. Ответ: `items` с `id`, `session_id`, `role`, "
        "`content`, `delivery_status` "
        "и `created_at`; `next_cursor` для следующей страницы."
    ),
)
async def list_dialog_messages(
    dialog_id: str,
    session: DatabaseSession,
    principal: DialogReader,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    cursor: Annotated[str | None, Query(max_length=1024)] = None,
) -> DialogMessagePageResponse:
    dialog = await _get_dialog(
        session,
        principal=principal,
        dialog_id=dialog_id,
        required_scope="dialogs:read",
    )
    statement = select(ChatMessage).where(
        ChatMessage.project_id == dialog.project_id,
        ChatMessage.session_id == dialog.id,
    )
    if cursor is not None:
        cursor_created_at, cursor_id = _decode_cursor(cursor)
        statement = statement.where(
            or_(
                ChatMessage.created_at < cursor_created_at,
                and_(
                    ChatMessage.created_at == cursor_created_at,
                    ChatMessage.id < cursor_id,
                ),
            )
        )
    messages = (
        await session.scalars(
            statement.order_by(ChatMessage.created_at.desc(), ChatMessage.id.desc()).limit(
                limit + 1
            )
        )
    ).all()
    has_more = len(messages) > limit
    page = messages[:limit]
    next_cursor = _encode_cursor(page[-1].created_at, page[-1].id) if has_more else None
    return DialogMessagePageResponse(
        items=[message for message in reversed(page)],
        next_cursor=next_cursor,
    )


@router.post(
    "/projects/{project_id}/dialogs",
    response_model=DialogIngressAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    responses=COMMON_ERROR_RESPONSES,
    description=(
        "Принимает входящее сообщение для проекта, фиксирует его в Inbox "
        "и ставит обработку в очередь worker-а. "
        "Вход: `project_id` в пути, JSON `channel_id`, `customer_id`, `external_chat_id`, "
        "необязательный `external_message_id` и `text` (1–20 000 символов), "
        "Bearer JWT и `Idempotency-Key`. "
        "Ответ 202: `status: accepted`, `event_id` и признак `duplicate`."
    ),
)
async def accept_dialog_message(
    project_id: str,
    body: DialogIngressRequest,
    session: DatabaseSession,
    principal: DialogWriter,
    idempotency_key: IdempotencyKey,
) -> DialogIngressAccepted:
    async with session.begin():
        await require_project_access(
            session,
            principal,
            project_id,
            permission=ProjectPermission.MANAGE,
            required_scopes=("dialogs:write",),
        )
        channel = await session.scalar(
            select(Channel.channel_id).where(
                Channel.project_id == project_id,
                Channel.channel_id == body.channel_id,
            )
        )
        if channel is None:
            raise LookupError(f"Channel {body.channel_id!r} does not exist")

        async def action() -> dict[str, Any]:
            correlation_id = uuid4().hex
            result = await ingest_channel_event(
                session,
                project_id=project_id,
                channel_id=body.channel_id,
                provider_event_id=idempotency_key,
                event_type="message",
                normalized_event=body.model_dump(mode="json"),
                correlation_id=correlation_id,
            )
            return {
                "status": "accepted",
                "event_id": result.event_id,
                "duplicate": result.duplicate,
            }

        response_data, _ = await execute_idempotently(
            session,
            scope=f"account:{principal.account_id}",
            operation=f"dialogs.ingress:{project_id}",
            key=idempotency_key,
            request_data=body.model_dump(mode="json"),
            action=action,
        )
    return DialogIngressAccepted.model_validate(response_data)


async def _queue_dialog_write(
    session: DatabaseSession,
    *,
    dialog: DialogSession,
    principal: DialogWriter,
    role: Literal["operator", "system"],
    text: str,
    idempotency_key: str,
) -> dict[str, Any]:
    message_id = str(uuid4())
    correlation_id = uuid4().hex
    digest = hashlib.sha256(
        f"{principal.account_id}:{dialog.id}:{role}:{idempotency_key}".encode()
    ).hexdigest()
    job = await enqueue_job(
        session,
        project_id=dialog.project_id,
        queue="inbound_dialog",
        kind="process_dialog_write",
        payload={
            "dialog_id": dialog.id,
            "message_id": message_id,
            "role": role,
            "text": text,
            "author_id": principal.user_id,
            "correlation_id": correlation_id,
        },
        idempotency_key=f"dialog-write:{digest}",
        correlation_id=correlation_id,
    )
    return {"status": "accepted", "job_id": job.id}


async def _submit_dialog_write(
    session: DatabaseSession,
    *,
    principal: DialogWriter,
    dialog_id: str,
    text: str,
    role: Literal["operator", "system"],
    idempotency_key: str,
) -> dict[str, Any]:
    async with session.begin():
        dialog = await _get_dialog(
            session,
            principal=principal,
            dialog_id=dialog_id,
            required_scope="dialogs:write",
            allow_project_members=True,
        )
        if dialog.state != "active":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Messages cannot be added to a closed dialog",
            )
        response_data, _ = await execute_idempotently(
            session,
            scope=f"account:{principal.account_id}",
            operation=f"dialogs.{role}:{dialog_id}",
            key=idempotency_key,
            request_data={"text": text},
            action=lambda: _queue_dialog_write(
                session,
                dialog=dialog,
                principal=principal,
                role=role,
                text=text,
                idempotency_key=idempotency_key,
            ),
        )
    return response_data


@router.post(
    "/dialogs/{dialog_id}/escalation/accept",
    response_model=DialogWriteAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Принять эскалацию диалога",
    description=(
        "Принимает открытую эскалацию активного диалога и передаёт действие "
        "фоновой задаче. Вход: `dialog_id` в пути, Bearer JWT со scope "
        "`dialogs:write` и заголовок `Idempotency-Key`; тело не требуется. "
        "Возвращает HTTP 202 с `status: accepted` и `job_id`. Возвращает 404, "
        "если открытая эскалация не найдена, и 409, если диалог неактивен."
    ),
    responses=COMMON_ERROR_RESPONSES,
)
async def accept_dialog_escalation(
    dialog_id: str,
    session: DatabaseSession,
    principal: DialogWriter,
    idempotency_key: IdempotencyKey,
) -> DialogWriteAccepted:
    async with session.begin():
        dialog = await _get_dialog(
            session,
            principal=principal,
            dialog_id=dialog_id,
            required_scope="dialogs:write",
            allow_project_members=True,
        )
        if dialog.state != "active":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Escalation cannot be accepted for a closed dialog",
            )

        async def queue_acceptance() -> dict[str, Any]:
            escalation = await session.scalar(
                select(Escalation).where(
                    Escalation.project_id == dialog.project_id,
                    Escalation.session_id == dialog.id,
                    Escalation.status.in_(("open", "searching")),
                )
            )
            if escalation is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Open escalation not found",
                )
            await accept_escalation_offer(
                session,
                account_id=principal.account_id,
                actor_user_id=principal.user_id,
                project_id=dialog.project_id,
                session_id=dialog.id,
                escalation_id=escalation.id,
            )
            correlation_id = uuid4().hex
            digest = hashlib.sha256(
                f"{principal.account_id}:{dialog.id}:escalation-accept:{idempotency_key}".encode()
            ).hexdigest()
            job = await enqueue_job(
                session,
                project_id=dialog.project_id,
                queue="inbound_dialog",
                kind="process_escalation_accept",
                payload={
                    "escalation_id": escalation.id,
                    "actor_user_id": principal.user_id,
                    "correlation_id": correlation_id,
                },
                idempotency_key=f"escalation-accept:{digest}",
                correlation_id=correlation_id,
            )
            return {"status": "accepted", "job_id": job.id}

        response_data, _ = await execute_idempotently(
            session,
            scope=f"account:{principal.account_id}",
            operation=f"dialogs.escalation.accept:{dialog_id}",
            key=idempotency_key,
            request_data={},
            action=queue_acceptance,
        )
    return DialogWriteAccepted.model_validate(response_data)


async def _read_cursor_identity(
    session: AsyncSession,
    *,
    dialog: DialogSession,
    principal: Principal,
) -> tuple[str, str]:
    account_id = await session.scalar(
        select(Project.account_id).where(Project.id == dialog.project_id)
    )
    if account_id is None:
        raise LookupError("Project not found")
    membership_id = await session.scalar(
        select(AccountMembership.id).where(
            AccountMembership.account_id == account_id,
            AccountMembership.user_id == principal.user_id,
            AccountMembership.status == "active",
        )
    )
    if membership_id is None:
        raise AuthorizationError("An active account membership is required")
    return account_id, membership_id


@router.get(
    "/dialogs/{dialog_id}/read-cursor",
    response_model=DialogReadCursorResponse,
    summary="Получить курсор прочтения диалога",
    description=(
        "Возвращает сохранённую позицию прочтения диалога для текущего оператора. "
        "Вход: `dialog_id` в пути и Bearer JWT со scope `dialogs:read`; тело "
        "не требуется. Ответ HTTP 200 содержит `dialog_id`, `membership_id`, "
        "`last_message_id` и `last_read_at`; значения курсора отсутствуют "
        "(равны `null`), если оператор ещё не сохранял позицию."
    ),
    responses=COMMON_ERROR_RESPONSES,
)
async def get_dialog_read_cursor(
    dialog_id: str,
    session: DatabaseSession,
    principal: DialogReader,
) -> DialogReadCursorResponse:
    async with session.begin():
        dialog = await _get_dialog(
            session,
            principal=principal,
            dialog_id=dialog_id,
            required_scope="dialogs:read",
        )
        _, membership_id = await _read_cursor_identity(
            session,
            dialog=dialog,
            principal=principal,
        )
        cursor = await session.scalar(
            select(DialogOperatorReadCursor).where(
                DialogOperatorReadCursor.session_id == dialog.id,
                DialogOperatorReadCursor.membership_id == membership_id,
            )
        )
        return DialogReadCursorResponse(
            dialog_id=dialog.id,
            membership_id=membership_id,
            last_message_id=cursor.last_message_id if cursor is not None else None,
            last_read_at=cursor.last_read_at if cursor is not None else None,
        )


@router.put(
    "/dialogs/{dialog_id}/read-cursor",
    response_model=DialogReadCursorResponse,
    summary="Обновить курсор прочтения диалога",
    description=(
        "Создаёт или обновляет позицию прочтения диалога для текущего оператора. "
        "Вход: `dialog_id` в пути, Bearer JWT со scope `dialogs:read` и JSON "
        "с необязательным `last_message_id`; переданное сообщение должно "
        "принадлежать этому диалогу. Возвращает HTTP 200 с актуальными "
        "`dialog_id`, `membership_id`, `last_message_id` и `last_read_at`. "
        "Возвращает 404, если диалог или указанное сообщение не найдено."
    ),
    responses=COMMON_ERROR_RESPONSES,
)
async def update_dialog_read_cursor(
        dialog_id: str,
        body: DialogReadCursorRequest,
        session: DatabaseSession,
        principal: DialogReader,
) -> DialogReadCursorResponse:
        async with session.begin():
            dialog = await _get_dialog(
                session,
                principal=principal,
                dialog_id=dialog_id,
                required_scope="dialogs:read",
            )
            account_id, membership_id = await _read_cursor_identity(
                session,
                dialog=dialog,
                principal=principal,
            )

            if body.last_message_id is not None:
                message_id = await session.scalar(
                    select(ChatMessage.id).where(
                        ChatMessage.id == body.last_message_id,
                        ChatMessage.project_id == dialog.project_id,
                        ChatMessage.session_id == dialog.id,
                    )
                )
                if message_id is None:
                    raise LookupError("Message does not belong to this dialog")

            statement = (
                pg_insert(DialogOperatorReadCursor)
                .values(
                    id=str(uuid4()),
                    account_id=account_id,
                    project_id=dialog.project_id,
                    session_id=dialog.id,
                    membership_id=membership_id,
                    last_message_id=body.last_message_id,
                    last_read_at=func.now(),
                    updated_at=func.now(),
                )
                .on_conflict_do_update(
                    constraint="uq_dialog_operator_read_cursors_membership_session",
                    set_={
                        "last_message_id": body.last_message_id,
                        "last_read_at": func.now(),
                        "updated_at": func.now(),
                    },
                )
                .returning(DialogOperatorReadCursor)
            )
            cursor = await session.scalar(statement)
            if cursor is None:
                raise RuntimeError("Dialog read cursor could not be saved")

            return DialogReadCursorResponse(
                dialog_id=dialog.id,
                membership_id=membership_id,
                last_message_id=cursor.last_message_id,
                last_read_at=cursor.last_read_at,
            )


@router.post(
    "/dialogs/{dialog_id}/escalation/resolve",
    response_model=DialogEscalationFinishResponse,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Завершить эскалацию диалога",
    description=(
        "Завершает открытую эскалацию активного диалога, снимает назначение "
        "оператора и паузу автоматизации, затем ставит финальное сообщение "
        "оператора в Outbox. Вход: `dialog_id` в пути, Bearer JWT со scope "
        "`dialogs:write` и заголовок `Idempotency-Key`; тело не требуется. "
        "Возвращает HTTP 202 с `status: resolved`, `operation_id` и "
        "`delivery_status: queued`; доставку можно отслеживать через API операций. "
        "Возвращает 404, если открытая эскалация не найдена, и 409, если диалог "
        "неактивен или занят."
    ),
    responses=COMMON_ERROR_RESPONSES,
)
async def finish_dialog_escalation(
        dialog_id: str,
        session: DatabaseSession,
        principal: DialogWriter,
        idempotency_key: IdempotencyKey,
) -> DialogEscalationFinishResponse:
        closing_text = ESCALATION_CLOSING_TEXT

        async with session.begin():
            dialog = await _get_dialog(
                session,
                principal=principal,
                dialog_id=dialog_id,
                required_scope="dialogs:write",
                allow_project_members=True,
            )
            if dialog.state != "active":
                raise HTTPException(
                    status_code=status.HTTP_409_CONFLICT,
                    detail={"code": "dialog_not_active", "message": "Dialog is not active."},
                )

            async def finish() -> dict[str, str]:
                escalation_id = await session.scalar(
                    select(Escalation.id).where(
                        Escalation.account_id == principal.account_id,
                        Escalation.project_id == dialog.project_id,
                        Escalation.session_id == dialog.id,
                        Escalation.status.in_(("open", "searching", "missed")),
                    )
                )
                if escalation_id is None:
                    raise LookupError("No open escalation exists for this dialog")

                escalation = await resolve_open_escalation(
                    session,
                    account_id=principal.account_id,
                    actor_user_id=principal.user_id,
                    escalation_id=escalation_id,
                    allow_owner_admin=True,
                    allow_project_operators=True,
                )
                lease = await acquire_session_lease(
                    session,
                    project_id=dialog.project_id,
                    session_id=dialog.id,
                    owner=f"api:escalation-finish:{principal.user_id}:{uuid4()}",
                    lease_seconds=30,
                )
                if lease is None:
                    raise HTTPException(
                        status_code=status.HTTP_409_CONFLICT,
                        detail={
                            "code": "dialog_busy",
                            "message": "Dialog is currently being processed.",
                        },
                    )

                dialog.automation_paused = False
                dialog.automation_resume_at = None
                correlation_id = str(uuid4())
                turn = await commit_turn(
                    session,
                    lease=lease,
                    inbound=None,
                    outbound=(
                        MessageInput(
                            role="operator",
                            content={"text": closing_text, "author_id": principal.user_id},
                        ),
                    ),
                    outbox=(
                        OutboundIntent(
                            payload={"text": closing_text},
                            idempotency_key=f"operator-finish:{dialog.id}:{idempotency_key}",
                            correlation_id=correlation_id,
                        ),
                    ),
                    correlation_id=correlation_id,
                )
                if len(turn.operation_ids) != 1:
                    raise RuntimeError("Dialog finish did not enqueue one delivery operation")
                operation = await session.get(BackgroundJob, turn.operation_ids[0])
                if operation is None:
                    raise RuntimeError("Dialog finish delivery operation was not persisted")
                if principal.role == AccountRole.OPERATOR:
                    operation.payload = {
                        **(operation.payload or {}),
                        "requested_by_user_id": principal.user_id,
                    }
                return {
                    "dialog_id": dialog.id,
                    "escalation_id": escalation.id,
                    "status": "resolved",
                    "operation_id": turn.operation_ids[0],
                    "delivery_status": "queued",
                }

            response_data, _ = await execute_idempotently(
                session,
                scope=f"account:{principal.account_id}",
                operation=f"dialogs.escalation.finish:{dialog_id}",
                key=idempotency_key,
                request_data={"text": closing_text},
                action=finish,
            )

        return DialogEscalationFinishResponse.model_validate(response_data)


@router.post(
    "/dialogs/{dialog_id}/escalations/{escalation_id}/claim",
    response_model=EscalationClaimed,
    summary="Взять пропущенную эскалацию в работу",
    description=(
        "Назначает текущего оператора на пропущенную эскалацию диалога. "
        "Вход: `dialog_id` и `escalation_id` в пути, Bearer JWT со scope "
        "`dialogs:write`, активное членство оператора в проекте и "
        "`Idempotency-Key`; тело не требуется. Возвращает HTTP 200 с "
        "`status: claimed`, `escalation_id` и `dialog_id`. Возвращает 404, "
        "если диалог или пропущенная эскалация не найдены, и 409, если диалог "
        "неактивен."
    ),
    responses=COMMON_ERROR_RESPONSES,
)
async def claim_missed_dialog_escalation(
    dialog_id: str,
    escalation_id: str,
    session: DatabaseSession,
    principal: DialogWriter,
    idempotency_key: IdempotencyKey,
) -> EscalationClaimed:
    async with session.begin():
        dialog = await session.scalar(
            select(DialogSession).where(DialogSession.id == dialog_id)
        )
        if dialog is None:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Dialog not found",
            )
        await require_project_belongs_to_account(
            session,
            account_id=principal.account_id,
            project_id=dialog.project_id,
        )
        if dialog.state != "active":
            raise HTTPException(
                status_code=status.HTTP_409_CONFLICT,
                detail="Escalation cannot be claimed for a closed dialog",
            )
        if not await has_active_project_operator_access(
            session,
            account_id=principal.account_id,
            project_id=dialog.project_id,
            user_id=principal.user_id,
        ):
            raise AuthorizationError("An active project operator membership is required")

        async def claim_escalation() -> dict[str, Any]:
            escalation = await session.scalar(
                select(Escalation).where(
                    Escalation.id == escalation_id,
                    Escalation.account_id == principal.account_id,
                    Escalation.project_id == dialog.project_id,
                    Escalation.session_id == dialog.id,
                    Escalation.status == "missed",
                )
            )
            if escalation is None:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="Missed escalation not found",
                )
            claimed = await claim_open_escalation(
                session,
                account_id=principal.account_id,
                actor_user_id=principal.user_id,
                escalation_id=escalation.id,
            )
            return {
                "status": "claimed",
                "escalation_id": claimed.id,
                "dialog_id": dialog.id,
            }

        response_data, _ = await execute_idempotently(
            session,
            scope=f"account:{principal.account_id}",
            operation=f"dialogs.escalation.claim:{dialog_id}:{escalation_id}",
            key=idempotency_key,
            request_data={},
            action=claim_escalation,
        )
    return EscalationClaimed.model_validate(response_data)


@router.get(
    "/projects/{project_id}/escalations",
    response_model=EscalationListResponse,
    summary="Получить эскалации проекта",
    description=(
        "Возвращает список эскалаций проекта с курсорной пагинацией. Вход: "
        "`project_id` в пути, параметры `limit` (1-100, по умолчанию 50) "
        "и `cursor`, Bearer JWT со scope `dialogs:read`; для оператора требуется "
        "активный доступ к проекту. Ответ HTTP 200 содержит `items` и "
        "`next_cursor`."
    ),
    responses=COMMON_ERROR_RESPONSES,
)
async def list_project_escalations(
    project_id: str,
    session: DatabaseSession,
    principal: DialogReader,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    cursor: Annotated[str | None, Query(max_length=1024)] = None,
) -> EscalationListResponse:
    require_scopes(principal, ("dialogs:read",))
    async with session.begin():
        await require_project_belongs_to_account(
            session,
            account_id=principal.account_id,
            project_id=project_id,
        )
        if not can_access_project(principal.role, ProjectPermission.READ):
            has_operator_access = await has_active_project_operator_access(
                session,
                account_id=principal.account_id,
                project_id=project_id,
                user_id=principal.user_id,
            )
            if principal.role != AccountRole.OPERATOR or not has_operator_access:
                raise AuthorizationError("Project escalation access is not allowed")

        statement = select(Escalation).where(
            Escalation.account_id == principal.account_id,
            Escalation.project_id == project_id,
            Escalation.status.in_(("open", "searching", "missed")),
        )
        if cursor is not None:
            cursor_created_at, cursor_id = _decode_cursor(cursor)
            statement = statement.where(
                or_(
                    Escalation.created_at < cursor_created_at,
                    and_(
                        Escalation.created_at == cursor_created_at,
                        Escalation.id < cursor_id,
                    ),
                )
            )
        escalations = (
            await session.scalars(
                statement.order_by(
                    Escalation.created_at.desc(),
                    Escalation.id.desc(),
                ).limit(limit + 1)
            )
        ).all()
        has_more = len(escalations) > limit
        page = escalations[:limit]
        next_cursor = (
            _encode_cursor(page[-1].created_at, page[-1].id)
            if has_more and page
            else None
        )
        items = [
            EscalationRead(
                id=escalation.id,
                dialog_id=escalation.session_id,
                project_id=escalation.project_id,
                reason=escalation.reason,
                summary=escalation.summary,
                assignee_membership_id=escalation.assignee_membership_id,
                status=escalation.status,
                sla_deadline=escalation.sla_deadline,
                offer_count=escalation.offer_count,
                offer_expires_at=escalation.offer_expires_at,
                missed_at=escalation.missed_at,
                created_at=escalation.created_at,
                updated_at=escalation.updated_at,
            )
            for escalation in page
        ]
    return EscalationListResponse(items=items, next_cursor=next_cursor)


@router.post(
    "/dialogs/{dialog_id}/messages",
    response_model=DialogWriteAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    responses=COMMON_ERROR_RESPONSES,
    description=(
        "Принимает текстовое сообщение оператора для активного диалога "
        "и передаёт его фоновой обработке. "
        "Вход: `dialog_id` в пути, JSON `text` (1–20 000 символов), "
        "Bearer JWT и `Idempotency-Key`. "
        "Ответ 202: `status: accepted` и `job_id` созданной фоновой задачи."
    ),
)
async def submit_operator_message(
    dialog_id: str,
    body: DialogTextRequest,
    session: DatabaseSession,
    principal: DialogWriter,
    idempotency_key: IdempotencyKey,
) -> DialogWriteAccepted:
    response_data = await _submit_dialog_write(
        session,
        principal=principal,
        dialog_id=dialog_id,
        text=body.text,
        role="operator",
        idempotency_key=idempotency_key,
    )
    return DialogWriteAccepted.model_validate(response_data)


@router.post(
    "/dialogs/{dialog_id}/notes",
    response_model=DialogWriteAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    responses=COMMON_ERROR_RESPONSES,
    description=(
        "Добавляет внутреннюю заметку в историю активного диалога; она не отправляется клиенту. "
        "Вход: `dialog_id` в пути, JSON `text` (1–20 000 символов), "
        "Bearer JWT и `Idempotency-Key`. "
        "Ответ 202: `status: accepted` и `job_id` созданной фоновой задачи."
    ),
)
async def submit_system_note(
    dialog_id: str,
    body: DialogTextRequest,
    session: DatabaseSession,
    principal: DialogWriter,
    idempotency_key: IdempotencyKey,
) -> DialogWriteAccepted:
    response_data = await _submit_dialog_write(
        session,
        principal=principal,
        dialog_id=dialog_id,
        text=body.text,
        role="system",
        idempotency_key=idempotency_key,
    )
    return DialogWriteAccepted.model_validate(response_data)
