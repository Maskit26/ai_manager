import base64
import binascii
import hashlib
import json
from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import uuid4

from fastapi import APIRouter, Header, HTTPException, Query, Response, status
from sqlalchemy import and_, func, or_, select
from sqlalchemy.dialects.postgresql import insert as pg_insert

from ai_seller_core.api.dependencies import (
    BillingAdminWriter,
    BillingReader,
    BuyerPrincipal,
    DatabaseSession,
    DialogReader,
    DialogWriter,
    IdempotencyKey,
    parse_customer_collection_revision,
    require_customer_context_idempotency_key,
)
from ai_seller_core.api.v1.schemas import (
    COMMON_ERROR_RESPONSES,
    BuyerLeadActionCommand,
    BuyerLeadActionReceipt,
    BuyerLeadProposalRead,
    CollectionRead,
    CustomerCapacityPurchaseCommand,
    CustomerCapacityPurchaseRead,
    CustomerCapacityRead,
    CustomerCardRead,
    CustomerCollectionReceipt,
    CustomerCollectionSkip,
    CustomerCollectionSubmit,
    CustomerLeadListResponse,
    CustomerLeadRead,
    CustomerLeadStatusPatch,
    CustomerListResponse,
    DialogEscalationFinishResponse,
    DialogIngressAccepted,
    DialogIngressRequest,
    DialogListResponse,
    DialogMessagePageResponse,
    DialogMessageRead,
    DialogRead,
    DialogTextRequest,
    DialogWriteAccepted,
    EscalationClaimed,
    EscalationListResponse,
    EscalationRead,
)
from ai_seller_core.dialog.session_service import MessageInput, OutboundIntent, commit_turn
from ai_seller_core.dialog.settings import QUESTIONS, form_description
from ai_seller_core.jobs.inbox import ingest_channel_event
from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence.access_policy import (
    AccountRole,
    AuthorizationError,
    ProjectPermission,
    can_access_project,
    require_scopes,
)
from ai_seller_core.persistence.application_models import Escalation
from ai_seller_core.persistence.authorization_service import (
    require_dialog_access,
    require_project_access,
    require_project_belongs_to_account,
    visible_dialog_ids,
)
from ai_seller_core.persistence.customer_service import (
    customer_capacity_state,
    list_customer_leads,
    list_customer_records,
    load_buyer_collection,
    patch_customer_lead_status,
    purchase_customer_capacity,
    read_customer_card,
    read_customer_lead,
    read_customer_record,
    require_customer_lead_access,
    skip_customer_collection,
    submit_customer_collection,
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
    DialogOperatorReadCursor,
    DialogSession,
    Project,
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
    return visible_dialog_ids(principal, project_id=project_id)


@router.get(
    "/projects/{project_id}/dialogs",
    summary="Получить список диалогов проекта",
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
    customer_record_id: Annotated[str | None, Query(max_length=36)] = None,
) -> DialogListResponse:
    require_scopes(principal, ("dialogs:read",))
    await require_project_belongs_to_account(
        session,
        account_id=principal.account_id,
        project_id=project_id,
    )

    statement = select(DialogSession).where(DialogSession.project_id == project_id)
    if customer_record_id is not None:
        await read_customer_record(
            session, principal=principal, project_id=project_id, customer_id=customer_record_id
        )
        statement = statement.where(DialogSession.customer_record_id == customer_record_id)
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
    summary="Получить диалог",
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
    summary="Получить историю сообщений диалога",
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
    items = list(reversed(page))
    next_cursor = _encode_cursor(page[-1].created_at, page[-1].id) if has_more else None
    last_read_message_id = None
    if items:
        account_id = await session.scalar(
            select(Project.account_id).where(Project.id == dialog.project_id)
        )
        membership_id = None
        if account_id is not None:
            membership_id = await session.scalar(
                select(AccountMembership.id).where(
                    AccountMembership.account_id == account_id,
                    AccountMembership.user_id == principal.user_id,
                    AccountMembership.status == "active",
                )
            )
        if membership_id is not None and account_id is not None:
            newest_message = items[-1]
            current_message_time = (
                select(ChatMessage.created_at)
                .where(
                    ChatMessage.id == DialogOperatorReadCursor.last_message_id,
                    ChatMessage.session_id == dialog.id,
                )
                .scalar_subquery()
            )
            can_advance = or_(
                DialogOperatorReadCursor.last_message_id.is_(None),
                current_message_time < newest_message.created_at,
                and_(
                    current_message_time == newest_message.created_at,
                    DialogOperatorReadCursor.last_message_id < newest_message.id,
                ),
            )
            cursor_insert = pg_insert(DialogOperatorReadCursor).values(
                id=str(uuid4()),
                account_id=account_id,
                project_id=dialog.project_id,
                session_id=dialog.id,
                membership_id=membership_id,
                last_message_id=newest_message.id,
                last_read_at=func.now(),
                updated_at=func.now(),
            )
            advanced = await session.scalar(
                cursor_insert.on_conflict_do_update(
                    constraint="uq_dialog_operator_read_cursors_membership_session",
                    set_={
                        "last_message_id": cursor_insert.excluded.last_message_id,
                        "last_read_at": func.now(),
                        "updated_at": func.now(),
                    },
                    where=can_advance,
                ).returning(DialogOperatorReadCursor.last_message_id)
            )
            if advanced is not None:
                last_read_message_id = advanced
            else:
                last_read_message_id = await session.scalar(
                    select(DialogOperatorReadCursor.last_message_id).where(
                        DialogOperatorReadCursor.session_id == dialog.id,
                        DialogOperatorReadCursor.membership_id == membership_id,
                    )
                )
            await session.commit()
    return DialogMessagePageResponse(
        items=[
            DialogMessageRead.model_validate(message).model_copy(
                update={
                    "content": {
                        "source": "customer_collection",
                        "text": "Служебное сообщение сбора контактов",
                    }
                }
            )
            if (
                "customers:contacts:read" not in principal.scopes
                and isinstance(message.content, dict)
                and message.content.get("source") == "customer_collection"
            )
            else message
            for message in items
        ],
        next_cursor=next_cursor,
        last_read_message_id=last_read_message_id,
    )


@router.post(
    "/projects/{project_id}/dialogs",
    summary="Принять входящее сообщение для проекта",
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
        dialog = await session.scalar(select(DialogSession).where(DialogSession.id == dialog_id))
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
            _encode_cursor(page[-1].created_at, page[-1].id) if has_more and page else None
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
    summary="Отправить сообщение оператора",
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
    summary="Добавить внутреннюю заметку в диалог",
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


@router.get("/chat/customer-collection", response_model=CollectionRead)
async def get_customer_collection(
    response: Response,
    session: DatabaseSession,
    context: BuyerPrincipal,
) -> dict[str, object]:
    async with session.begin():
        record, settings = await load_buyer_collection(session, context)
        result = {
            "collection_id": record.id,
            "status": record.status,
            "next_field": record.next_field,
            "revision": record.revision,
            "schema": form_description(settings),
            "question": QUESTIONS.get(record.next_field),
            "actions": (
                []
                if record.status in {"completed", "skipped"}
                else [{"action": "skip_form", "label": "Продолжить без контактов"}]
            )
            + (
                [
                    {
                        "action": "skip",
                        "label": "\u041f\u0440\u043e\u043f\u0443\u0441\u0442\u0438\u0442\u044c",
                    }
                ]
                if record.next_field == "email"
                else []
            ),
        }
    response.headers.update({"ETag": f'"{record.revision}"', "Cache-Control": "no-store"})
    return result


@router.post("/chat/customer-collection", response_model=CustomerCollectionReceipt)
async def post_customer_collection(
    body: CustomerCollectionSubmit,
    response: Response,
    session: DatabaseSession,
    context: BuyerPrincipal,
    if_match: str | None = Header(default=None, alias="If-Match"),
    key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, object]:
    async with session.begin():
        # Authentication and tenant binding precede header/idempotency checks.
        await load_buyer_collection(session, context, for_update=True)
        expected = parse_customer_collection_revision(if_match)
        idempotency_key = require_customer_context_idempotency_key(key)
        receipt = await submit_customer_collection(
            session,
            context=context,
            expected_revision=expected,
            idempotency_key=idempotency_key,
            values={"name": body.name, "phone": body.phone, "email": body.email},
            consent_version=body.consent.version,
            accepted=body.consent.accepted,
        )
    response.headers.update({"ETag": f'"{receipt["revision"]}"', "Cache-Control": "no-store"})
    return receipt


@router.post("/chat/customer-collection/skip", response_model=CustomerCollectionReceipt)
async def post_skip_customer_collection(
    body: CustomerCollectionSkip,
    response: Response,
    session: DatabaseSession,
    context: BuyerPrincipal,
    if_match: str | None = Header(default=None, alias="If-Match"),
    key: str | None = Header(default=None, alias="Idempotency-Key"),
) -> dict[str, object]:
    async with session.begin():
        await load_buyer_collection(session, context, for_update=True)
        receipt = await skip_customer_collection(
            session,
            context=context,
            expected_revision=parse_customer_collection_revision(if_match),
            idempotency_key=require_customer_context_idempotency_key(key),
        )
    response.headers.update({"ETag": f'"{receipt["revision"]}"', "Cache-Control": "no-store"})
    return receipt


@router.get("/projects/{project_id}/customers", response_model=CustomerListResponse)
async def list_project_customers(
    project_id: str,
    session: DatabaseSession,
    principal: DialogReader,
    response: Response,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    cursor: Annotated[str | None, Query(max_length=1024)] = None,
    channel_id: Annotated[str | None, Query(max_length=100)] = None,
    channel_type: Annotated[str | None, Query(max_length=50)] = None,
    collection_status: Literal["pending", "collecting", "completed", "skipped"] | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
):
    if any(value is not None and value.tzinfo is None for value in (since, until)):
        raise HTTPException(422, "Date filters must include a timezone")
    if since is not None and until is not None and since >= until:
        raise HTTPException(422, "since must be earlier than until")
    async with session.begin():
        page, has_more = await list_customer_records(
            session,
            principal=principal,
            project_id=project_id,
            limit=limit,
            after=_decode_cursor(cursor) if cursor is not None else None,
            channel_id=channel_id,
            channel_type=channel_type,
            collection_status=collection_status,
            since=since,
            until=until,
        )
    response.headers["Cache-Control"] = "no-store"
    return {
        "items": page,
        "next_cursor": _encode_cursor(page[-1]["created_at"], page[-1]["id"])
        if has_more and page
        else None,
    }


@router.get("/projects/{project_id}/customers/{customer_id}", response_model=CustomerCardRead)
async def get_project_customer(
    project_id: str,
    customer_id: str,
    session: DatabaseSession,
    principal: DialogReader,
    response: Response,
):
    async with session.begin():
        result = await read_customer_card(
            session, principal=principal, project_id=project_id, customer_id=customer_id
        )
    response.headers.update({"ETag": f'"{result["revision"]}"', "Cache-Control": "no-store"})
    return result


@router.get("/projects/{project_id}/leads", response_model=CustomerLeadListResponse)
async def list_project_leads(
    project_id: str,
    session: DatabaseSession,
    principal: DialogReader,
    response: Response,
    limit: Annotated[int, Query(ge=1, le=100)] = 50,
    cursor: Annotated[str | None, Query(max_length=1024)] = None,
    customer_id: Annotated[str | None, Query(max_length=36)] = None,
    session_id: Annotated[str | None, Query(max_length=100)] = None,
    status_filter: Annotated[
        Literal["new", "in_progress", "completed", "cancelled"] | None, Query(alias="status")
    ] = None,
):
    async with session.begin():
        page, has_more = await list_customer_leads(
            session,
            principal=principal,
            project_id=project_id,
            limit=limit,
            after=_decode_cursor(cursor) if cursor is not None else None,
            customer_id=customer_id,
            session_id=session_id,
            status=status_filter,
        )
    response.headers["Cache-Control"] = "no-store"
    return {
        "items": page,
        "next_cursor": _encode_cursor(page[-1]["created_at"], page[-1]["id"])
        if has_more and page
        else None,
    }


@router.get("/projects/{project_id}/leads/{lead_id}", response_model=CustomerLeadRead)
async def get_project_lead(
    project_id: str,
    lead_id: str,
    session: DatabaseSession,
    principal: DialogReader,
    response: Response,
):
    async with session.begin():
        result = await read_customer_lead(
            session, principal=principal, project_id=project_id, lead_id=lead_id
        )
    response.headers.update({"ETag": f'"{result["revision"]}"', "Cache-Control": "no-store"})
    return result


@router.patch("/projects/{project_id}/leads/{lead_id}", response_model=CustomerLeadRead)
async def patch_project_lead(
    project_id: str,
    lead_id: str,
    payload: CustomerLeadStatusPatch,
    session: DatabaseSession,
    principal: DialogWriter,
    response: Response,
    if_match: str | None = Header(default=None, alias="If-Match"),
    key: str | None = Header(default=None, alias="Idempotency-Key"),
):
    async with session.begin():
        await require_customer_lead_access(
            session, principal=principal, project_id=project_id, lead_id=lead_id, write=True
        )
        result = await patch_customer_lead_status(
            session,
            principal=principal,
            project_id=project_id,
            lead_id=lead_id,
            status=payload.status,
            expected_revision=parse_customer_collection_revision(if_match),
            idempotency_key=require_customer_context_idempotency_key(key),
        )
    response.headers.update({"ETag": f'"{result["revision"]}"', "Cache-Control": "no-store"})
    return result


@router.get("/projects/{project_id}/customer-capacity", response_model=CustomerCapacityRead)
async def get_project_customer_capacity(
    project_id: str,
    session: DatabaseSession,
    principal: BillingReader,
    response: Response,
):
    if principal.role not in {AccountRole.OWNER, AccountRole.ADMIN}:
        raise AuthorizationError("Customer capacity is restricted to account owners and admins")
    async with session.begin():
        project = await require_project_belongs_to_account(
            session, account_id=principal.account_id, project_id=project_id
        )
        result = await customer_capacity_state(session, project=project)
    response.headers.update({"ETag": f'"{result["revision"]}"', "Cache-Control": "no-store"})
    return result


@router.post(
    "/projects/{project_id}/customer-capacity/purchases",
    response_model=CustomerCapacityPurchaseRead,
    status_code=201,
)
async def post_project_customer_capacity_purchase(
    project_id: str,
    body: CustomerCapacityPurchaseCommand,
    session: DatabaseSession,
    principal: BillingAdminWriter,
    response: Response,
    if_match: str | None = Header(default=None, alias="If-Match"),
    key: str | None = Header(default=None, alias="Idempotency-Key"),
):
    async with session.begin():
        await require_project_belongs_to_account(
            session, account_id=principal.account_id, project_id=project_id
        )
        result = await purchase_customer_capacity(
            session,
            account_id=principal.account_id,
            project_id=project_id,
            actor_id=principal.user_id,
            expected_revision=parse_customer_collection_revision(if_match),
            idempotency_key=require_customer_context_idempotency_key(key),
            request_data=body.model_dump(),
        )
    response.headers.update(
        {"ETag": f'"{result["capacity_revision"]}"', "Cache-Control": "no-store"}
    )
    return result


@router.get("/chat/lead-proposals/{proposal_id}", response_model=BuyerLeadProposalRead)
async def get_buyer_lead_proposal(
    proposal_id: str,
    response: Response,
    session: DatabaseSession,
    context: BuyerPrincipal,
):
    from ai_seller_core.persistence.customer_service import read_buyer_lead_proposal

    async with session.begin():
        result = await read_buyer_lead_proposal(session, context=context, proposal_id=proposal_id)
    response.headers.update({"ETag": f'"{result["revision"]}"', "Cache-Control": "no-store"})
    return result


@router.post("/chat/lead-proposals/{proposal_id}/actions", response_model=BuyerLeadActionReceipt)
async def post_buyer_lead_action(
    proposal_id: str,
    body: BuyerLeadActionCommand,
    response: Response,
    session: DatabaseSession,
    context: BuyerPrincipal,
    if_match: str | None = Header(default=None, alias="If-Match"),
    key: str | None = Header(default=None, alias="Idempotency-Key"),
):
    from ai_seller_core.persistence.customer_service import (
        _buyer_lead_command_scope,
        submit_buyer_lead_action,
    )

    async with session.begin():
        await _buyer_lead_command_scope(session, context=context, proposal_id=proposal_id)
        result = await submit_buyer_lead_action(
            session,
            context=context,
            proposal_id=proposal_id,
            payload=body.payload,
            expected_revision=parse_customer_collection_revision(if_match),
            idempotency_key=require_customer_context_idempotency_key(key),
        )
    response.headers.update({"ETag": f'"{result["revision"]}"', "Cache-Control": "no-store"})
    return result


@router.post(
    "/chat/lead-proposals/{proposal_id}/presentations", response_model=BuyerLeadActionReceipt
)
async def post_buyer_lead_presentation(
    proposal_id: str,
    body: BuyerLeadActionCommand,
    response: Response,
    session: DatabaseSession,
    context: BuyerPrincipal,
    if_match: str | None = Header(default=None, alias="If-Match"),
    key: str | None = Header(default=None, alias="Idempotency-Key"),
):
    from ai_seller_core.persistence.customer_service import (
        _buyer_lead_command_scope,
        acknowledge_buyer_lead_presentation,
    )

    async with session.begin():
        await _buyer_lead_command_scope(session, context=context, proposal_id=proposal_id)
        result = await acknowledge_buyer_lead_presentation(
            session,
            context=context,
            proposal_id=proposal_id,
            payload=body.payload,
            expected_revision=parse_customer_collection_revision(if_match),
            idempotency_key=require_customer_context_idempotency_key(key),
        )
    response.headers.update({"ETag": f'"{result["revision"]}"', "Cache-Control": "no-store"})
    return result
