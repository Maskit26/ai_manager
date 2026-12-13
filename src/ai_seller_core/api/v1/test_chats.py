from collections.abc import Awaitable, Callable
from datetime import datetime
from decimal import Decimal
from typing import Any, Literal
from uuid import UUID, uuid4

from fastapi import APIRouter, status
from pydantic import BaseModel, ConfigDict, Field, ValidationError
from sqlalchemy import delete, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.api.dependencies import (
    AgentReader,
    AgentWriter,
    DatabaseSession,
    IdempotencyKey,
)
from ai_seller_core.api.v1.schemas import COMMON_ERROR_RESPONSES
from ai_seller_core.dialog.scenario_runtime import ScenarioRuntime
from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence.access_policy import (
    Principal,
    ProjectPermission,
)
from ai_seller_core.persistence.agent_releases import get_agent_state
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.idempotency_service import execute_idempotently
from ai_seller_core.persistence.models import (
    Agent,
    AgentDraft,
    AgentTestChatEvent,
    AgentTestMessage,
    AgentTestSession,
    BackgroundJob,
)


class AgentTestChatApiError(Exception):
    def __init__(self, *, status_code: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code


class TestChatMessageCreateRequest(BaseModel):
    content: str = Field(min_length=1, max_length=10000)

    model_config = ConfigDict(extra="forbid")


class TestChatMessageRead(BaseModel):
    message_id: UUID
    run_id: UUID
    role: Literal["user", "assistant"]
    content: str
    created_at: datetime
    status: Literal["pending", "processing", "succeeded", "failed"]
    draft_revision: int | None = None
    handoff_preview: dict[str, str] | None = None
    failure_code: str | None = None
    input_tokens: int | None = Field(default=None, ge=0)
    output_tokens: int | None = Field(default=None, ge=0)
    dancoin_cost: Decimal | None = Field(default=None, ge=0)


class TestChatSessionRead(BaseModel):
    test_session_id: UUID
    current_run_id: UUID
    status: Literal["active", "paused"]
    is_paused: bool
    last_activity_at: datetime


class TestChatMessagesRead(BaseModel):
    items: list[TestChatMessageRead]
    next_cursor: str | None = None


class TestChatOperationAccepted(BaseModel):
    status: Literal["accepted"] = "accepted"
    operation_id: UUID
    message_id: UUID


class TestChatControlOperationAccepted(BaseModel):
    status: Literal["accepted"] = "accepted"
    operation_id: UUID


router = APIRouter(
    prefix="/projects/{project_id}/agent/test-sessions",
    tags=["agent-test-chat"],
    responses=COMMON_ERROR_RESPONSES,
)


def _session_response(test_session: AgentTestSession) -> dict[str, Any]:
    return TestChatSessionRead(
        test_session_id=test_session.id,
        current_run_id=test_session.current_run_id,
        status="paused" if test_session.is_paused else "active",
        is_paused=test_session.is_paused,
        last_activity_at=test_session.last_activity_at,
    ).model_dump(mode="json")


def _message_response(message: AgentTestMessage) -> dict[str, Any]:
    return TestChatMessageRead(
        message_id=message.id,
        run_id=message.run_id,
        role=message.role,
        content=message.content,
        created_at=message.created_at,
        status=message.status,
        draft_revision=message.draft_revision,
        input_tokens=message.input_tokens,
        output_tokens=message.output_tokens,
        dancoin_cost=message.dancoin_cost,
        failure_code=message.failure_code,
        handoff_preview=(
            {"reason": message.handoff_preview_reason}
            if message.handoff_preview_reason is not None
            else None
        ),
    ).model_dump(mode="json")


async def _execute_test_chat_write(
    session: AsyncSession,
    *,
    principal: Principal,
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


async def _require_project_manager(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
) -> None:
    await require_project_access(
        session,
        principal,
        project_id,
        permission=ProjectPermission.MANAGE,
    )


async def _load_test_session(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    test_session_id: str,
    for_update: bool = False,
) -> AgentTestSession:
    statement = select(AgentTestSession).where(
        AgentTestSession.id == test_session_id,
        AgentTestSession.project_id == project_id,
        AgentTestSession.created_by_user_id == principal.user_id,
    )
    if for_update:
        statement = statement.with_for_update()
    test_session = await session.scalar(statement)
    if test_session is None:
        raise AgentTestChatApiError(
            status_code=404,
            code="test_session_not_found",
            message="Test chat session was not found",
        )
    return test_session


async def _queue_message(
    session: AsyncSession,
    *,
    test_session: AgentTestSession,
    message: AgentTestMessage,
    draft_revision: int,
) -> TestChatOperationAccepted:
    job = await enqueue_job(
        session,
        project_id=test_session.project_id,
        queue="inbound_dialog",
        kind="process_agent_test_chat_message",
        payload={
            "test_session_id": test_session.id,
            "message_id": message.id,
            "run_id": message.run_id,
            "draft_revision": draft_revision,
        },
        idempotency_key=f"agent-test-chat:{message.id}",
        correlation_id=message.id,
    )
    session.add(
        AgentTestChatEvent(
            test_session_id=test_session.id,
            event_type="test.operation.updated",
            operation_id=job.id,
            status="queued",
        )
    )
    return TestChatOperationAccepted(
        operation_id=job.id,
        message_id=message.id,
    )


async def _queue_control_operation(
    session: AsyncSession,
    *,
    test_session: AgentTestSession,
    action: Literal["restart", "pause", "resume"],
    next_run_id: str | None,
) -> UUID:
    payload: dict[str, str] = {
        "test_session_id": test_session.id,
        "action": action,
        "current_run_id": test_session.current_run_id,
    }
    if next_run_id is not None:
        payload["next_run_id"] = next_run_id
    job = await enqueue_job(
        session,
        project_id=test_session.project_id,
        queue="inbound_dialog",
        kind="process_agent_test_chat_control",
        payload=payload,
        idempotency_key=f"agent-test-chat-control:{uuid4()}",
        correlation_id=test_session.id,
    )
    session.add(
        AgentTestChatEvent(
            test_session_id=test_session.id,
            event_type="test.operation.updated",
            operation_id=job.id,
            status="queued",
        )
    )
    return UUID(job.id)


async def _pending_control_actions(
    session: AsyncSession,
    *,
    test_session: AgentTestSession,
) -> set[str]:
    jobs = (
        await session.scalars(
            select(BackgroundJob).where(
                BackgroundJob.project_id == test_session.project_id,
                BackgroundJob.kind == "process_agent_test_chat_control",
                BackgroundJob.status.in_(("pending", "retrying", "processing")),
            )
        )
    ).all()
    actions: set[str] = set()
    for job in jobs:
        if job.payload.get("test_session_id") != test_session.id:
            continue
        action = job.payload.get("action")
        if isinstance(action, str):
            actions.add(action)
    return actions


def _record_session_updated(
    session: AsyncSession,
    test_session: AgentTestSession,
) -> None:
    session.add(
        AgentTestChatEvent(
            test_session_id=test_session.id,
            event_type="test.session.updated",
        )
    )


def _record_message_created(
    session: AsyncSession,
    test_session: AgentTestSession,
    message: AgentTestMessage,
) -> None:
    session.add(
        AgentTestChatEvent(
            test_session_id=test_session.id,
            event_type="test.message.created",
            message_id=message.id,
        )
    )


async def _validate_current_draft(
    session: AsyncSession,
    *,
    project_id: str,
    agent_id: str,
) -> AgentDraft:
    draft = await session.scalar(
        select(AgentDraft).where(
            AgentDraft.project_id == project_id,
            AgentDraft.agent_id == agent_id,
        )
    )
    if draft is None:
        raise LookupError("Agent draft is missing")
    try:
        ScenarioRuntime(draft.config)
    except (ValidationError, ValueError) as error:
        raise AgentTestChatApiError(
            status_code=422,
            code="invalid_agent_config",
            message="The current draft cannot be run in the test chat",
        ) from error
    return draft


@router.post(
    "",
    response_model=TestChatSessionRead,
    status_code=status.HTTP_201_CREATED,
    summary="Создать текущий изолированный тестовый чат",
    description=(
        "Создаёт текущую изолированную тестовую сессию агента проекта. Вход: "
        "`project_id` в пути, Bearer JWT с правом `MANAGE` и заголовок "
        "`Idempotency-Key`; тело не требуется. Возвращает HTTP 201 с "
        "`test_session_id`, `current_run_id` и состоянием сессии. Возвращает "
        "409, если сессия уже существует, 404, если агент не найден, и 422, "
        "если конфигурация draft невалидна."
    ),
)
async def create_test_chat(
    project_id: UUID,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> TestChatSessionRead:
    async def action() -> dict[str, Any]:
        await _require_project_manager(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        agent, _ = await get_agent_state(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        locked_agent = await session.scalar(
            select(Agent)
            .where(Agent.id == agent.id, Agent.project_id == str(project_id))
            .with_for_update()
        )
        if locked_agent is None:
            raise LookupError("Agent not found")
        existing = await session.scalar(
            select(AgentTestSession).where(
                AgentTestSession.project_id == str(project_id),
                AgentTestSession.agent_id == locked_agent.id,
                AgentTestSession.created_by_user_id == principal.user_id,
            )
        )
        if existing is not None:
            raise AgentTestChatApiError(
                status_code=409,
                code="test_session_exists",
                message="The current test chat already exists",
            )
        test_session = AgentTestSession(
            project_id=str(project_id),
            agent_id=locked_agent.id,
            created_by_user_id=principal.user_id,
        )
        session.add(test_session)
        await session.flush()
        _record_session_updated(session, test_session)
        return _session_response(test_session)

    response_data = await _execute_test_chat_write(
        session,
        principal=principal,
        operation=f"agents.test_chat.create:{project_id}",
        idempotency_key=idempotency_key,
        request_data={"project_id": str(project_id)},
        action=action,
    )
    return TestChatSessionRead.model_validate(response_data)


@router.get(
    "/current",
    response_model=TestChatSessionRead,
    summary="Получить текущий изолированный тестовый чат",
    description=(
        "Возвращает текущую изолированную тестовую сессию агента проекта для "
        "пользователя, которому она принадлежит. Вход: `project_id` в пути "
        "и Bearer JWT; тело не требуется. Ответ HTTP 200 содержит данные "
        "сессии. Если сессия отсутствует или недоступна, возвращается 404."
    ),
)
async def get_current_test_chat(
    project_id: UUID,
    principal: AgentReader,
    session: DatabaseSession,
) -> TestChatSessionRead:
    async with session.begin():
        agent, _ = await get_agent_state(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        test_session = await session.scalar(
            select(AgentTestSession).where(
                AgentTestSession.project_id == str(project_id),
                AgentTestSession.agent_id == agent.id,
                AgentTestSession.created_by_user_id == principal.user_id,
            )
        )
        if test_session is None:
            raise AgentTestChatApiError(
                status_code=404,
                code="test_session_not_found",
                message="Test chat session was not found",
            )
        response_data = _session_response(test_session)
    return TestChatSessionRead.model_validate(response_data)


@router.get(
    "/{test_session_id}",
    response_model=TestChatSessionRead,
    summary="Получить изолированный тестовый чат",
    description=(
        "Возвращает изолированную тестовую сессию по идентификатору. Вход: "
        "`project_id` и `test_session_id` (UUID) в пути, Bearer JWT; тело "
        "не требуется. Доступна только создавшему её пользователю. Ответ "
        "HTTP 200 содержит данные сессии; если сессия отсутствует или "
        "недоступна, возвращается 404."
    ),
)
async def get_test_chat(
    project_id: UUID,
    test_session_id: UUID,
    principal: AgentReader,
    session: DatabaseSession,
) -> TestChatSessionRead:
    async with session.begin():
        await get_agent_state(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        test_session = await _load_test_session(
            session,
            principal=principal,
            project_id=str(project_id),
            test_session_id=str(test_session_id),
        )
        response_data = _session_response(test_session)
    return TestChatSessionRead.model_validate(response_data)


@router.get(
    "/{test_session_id}/messages",
    response_model=TestChatMessagesRead,
    summary="Получить историю текущего тестового чата",
    description=(
        "Возвращает сообщения текущего прогона изолированного тест-чата. "
        "Вход: `project_id` и `test_session_id` в пути, Bearer JWT; тело "
        "не требуется. Ответ HTTP 200 содержит `items` и `next_cursor` "
        "(сейчас всегда `null`); если сессия недоступна, возвращается 404."
    ),
)
async def get_test_chat_messages(
    project_id: UUID,
    test_session_id: UUID,
    principal: AgentReader,
    session: DatabaseSession,
) -> TestChatMessagesRead:
    async with session.begin():
        await get_agent_state(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        test_session = await _load_test_session(
            session,
            principal=principal,
            project_id=str(project_id),
            test_session_id=str(test_session_id),
        )
        messages = (
            await session.scalars(
                select(AgentTestMessage)
                .where(
                    AgentTestMessage.test_session_id == test_session.id,
                    AgentTestMessage.run_id == test_session.current_run_id,
                )
                .order_by(AgentTestMessage.created_at, AgentTestMessage.id)
            )
        ).all()
        response_data = {
            "items": [_message_response(message) for message in messages],
            "next_cursor": None,
        }
    return TestChatMessagesRead.model_validate(response_data)


@router.post(
    "/{test_session_id}/messages",
    response_model=TestChatOperationAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Отправить сообщение в изолированный тестовый чат",
    description=(
        "Принимает пользовательское сообщение и ставит его обработку в очередь "
        "изолированного тест-чата. Вход: `project_id` и `test_session_id` "
        "в пути, JSON с `content` длиной 1-10000 символов, Bearer JWT с правом "
        "`MANAGE` и заголовок `Idempotency-Key`. Возвращает HTTP 202 с "
        "`status: accepted`, `operation_id` и `message_id`. Возвращает 409, "
        "если сессия на паузе или уже обрабатывает операцию, и 422, если draft "
        "невалиден."
    ),
)
async def send_test_chat_message(
    project_id: UUID,
    test_session_id: UUID,
    body: TestChatMessageCreateRequest,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> TestChatOperationAccepted:
    async def action() -> dict[str, Any]:
        await _require_project_manager(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        test_session = await _load_test_session(
            session,
            principal=principal,
            project_id=str(project_id),
            test_session_id=str(test_session_id),
            for_update=True,
        )
        if test_session.is_paused:
            raise AgentTestChatApiError(
                status_code=409,
                code="test_session_paused",
                message="The test chat is paused",
            )
        pending_actions = await _pending_control_actions(
            session,
            test_session=test_session,
        )
        if "pause" in pending_actions:
            raise AgentTestChatApiError(
                status_code=409,
                code="test_session_paused",
                message="The test chat is pausing",
            )
        if "restart" in pending_actions:
            raise AgentTestChatApiError(
                status_code=409,
                code="test_chat_operation_pending",
                message="A test-chat operation is already pending",
            )
        latest_message = await session.scalar(
            select(AgentTestMessage)
            .where(AgentTestMessage.test_session_id == test_session.id)
            .order_by(
                AgentTestMessage.created_at.desc(),
                AgentTestMessage.id.desc(),
            )
            .limit(1)
        )
        if latest_message is not None and latest_message.status in {
            "pending",
            "processing",
        }:
            raise AgentTestChatApiError(
                status_code=409,
                code="test_chat_operation_pending",
                message="Wait for the current test-chat operation to finish",
            )
        draft = await _validate_current_draft(
            session,
            project_id=test_session.project_id,
            agent_id=test_session.agent_id,
        )
        message = AgentTestMessage(
            test_session_id=test_session.id,
            run_id=test_session.current_run_id,
            role="user",
            content=body.content,
        )
        session.add(message)
        await session.flush()
        test_session.last_activity_at = func.now()
        _record_message_created(session, test_session, message)
        _record_session_updated(session, test_session)
        accepted = await _queue_message(
            session,
            test_session=test_session,
            message=message,
            draft_revision=draft.revision,
        )
        return accepted.model_dump(mode="json")

    response_data = await _execute_test_chat_write(
        session,
        principal=principal,
        operation=f"agents.test_chat.message:{test_session_id}",
        idempotency_key=idempotency_key,
        request_data={
            "project_id": str(project_id),
            "test_session_id": str(test_session_id),
            **body.model_dump(mode="json"),
        },
        action=action,
    )
    return TestChatOperationAccepted.model_validate(response_data)


@router.patch(
    "/{test_session_id}/messages/{message_id}",
    response_model=TestChatOperationAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Изменить последнее сообщение пользователя в изолированном тестовом чате",
    description=(
        "Заменяет последнее пользовательское сообщение в изолированном тест-чате "
        "и ставит его повторную обработку в очередь с сохранением предшествующего "
        "контекста. Вход: `project_id`, `test_session_id` и `message_id` (UUID) "
        "в пути, JSON с `content` длиной 1-10000 символов, Bearer JWT с правом "
        "`MANAGE` и заголовок `Idempotency-Key`. Возвращает HTTP 202 с "
        "`status: accepted`, `operation_id` и `message_id`. Редактировать можно "
        "только последнее сообщение пользователя; иначе возвращается 409."
    ),
)
async def edit_last_test_chat_message(
    project_id: UUID,
    test_session_id: UUID,
    message_id: UUID,
    body: TestChatMessageCreateRequest,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> TestChatOperationAccepted:
    async def action() -> dict[str, Any]:
        await _require_project_manager(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        test_session = await _load_test_session(
            session,
            principal=principal,
            project_id=str(project_id),
            test_session_id=str(test_session_id),
            for_update=True,
        )
        if test_session.is_paused:
            raise AgentTestChatApiError(
                status_code=409,
                code="test_session_paused",
                message="The test chat is paused",
            )
        pending_actions = await _pending_control_actions(
            session,
            test_session=test_session,
        )
        if "pause" in pending_actions:
            raise AgentTestChatApiError(
                status_code=409,
                code="test_session_paused",
                message="The test chat is pausing",
            )
        if "restart" in pending_actions:
            raise AgentTestChatApiError(
                status_code=409,
                code="test_chat_operation_pending",
                message="A test-chat operation is already pending",
            )
        draft = await _validate_current_draft(
            session,
            project_id=test_session.project_id,
            agent_id=test_session.agent_id,
        )
        messages = (
            await session.scalars(
                select(AgentTestMessage)
                .where(
                    AgentTestMessage.test_session_id == test_session.id,
                    AgentTestMessage.run_id == test_session.current_run_id,
                )
                .order_by(AgentTestMessage.created_at, AgentTestMessage.id)
                .with_for_update()
            )
        ).all()
        target_index = next(
            (
                index
                for index, message in enumerate(messages)
                if message.id == str(message_id)
            ),
            None,
        )
        if target_index is None:
            raise AgentTestChatApiError(
                status_code=404,
                code="test_message_not_found",
                message="Test chat message was not found",
            )
        last_user_index = next(
            (
                index
                for index in range(len(messages) - 1, -1, -1)
                if messages[index].role == "user"
            ),
            None,
        )
        if (
            messages[target_index].role != "user"
            or target_index != last_user_index
        ):
            raise AgentTestChatApiError(
                status_code=409,
                code="test_message_not_editable",
                message="Only the last user message can be edited",
            )
        if any(
            message.status not in {"succeeded", "failed"}
            for message in messages[target_index + 1 :]
        ):
            raise AgentTestChatApiError(
                status_code=409,
                code="test_chat_operation_pending",
                message="Wait for the current test-chat operation to finish",
            )

        await session.execute(
            delete(AgentTestMessage).where(
                AgentTestMessage.id.in_(
                    [message.id for message in messages[target_index:]]
                )
            )
        )
        replacement = AgentTestMessage(
            test_session_id=test_session.id,
            run_id=test_session.current_run_id,
            role="user",
            content=body.content,
        )
        session.add(replacement)
        await session.flush()
        test_session.last_activity_at = func.now()
        _record_message_created(session, test_session, replacement)
        _record_session_updated(session, test_session)
        accepted = await _queue_message(
            session,
            test_session=test_session,
            message=replacement,
            draft_revision=draft.revision,
        )
        return accepted.model_dump(mode="json")

    response_data = await _execute_test_chat_write(
        session,
        principal=principal,
        operation=f"agents.test_chat.message.edit:{test_session_id}",
        idempotency_key=idempotency_key,
        request_data={
            "project_id": str(project_id),
            "test_session_id": str(test_session_id),
            "message_id": str(message_id),
            **body.model_dump(mode="json"),
        },
        action=action,
    )
    return TestChatOperationAccepted.model_validate(response_data)


async def _control_test_chat(
    *,
    project_id: UUID,
    test_session_id: UUID,
    action_name: Literal["restart", "pause", "resume"],
    principal: AgentWriter,
    session: AsyncSession,
    idempotency_key: str,
) -> TestChatControlOperationAccepted:
    async def action() -> dict[str, Any]:
        await _require_project_manager(
            session,
            principal=principal,
            project_id=str(project_id),
        )
        test_session = await _load_test_session(
            session,
            principal=principal,
            project_id=str(project_id),
            test_session_id=str(test_session_id),
            for_update=True,
        )
        next_run_id = str(uuid4()) if action_name == "restart" else None
        operation_id = await _queue_control_operation(
            session,
            test_session=test_session,
            action=action_name,
            next_run_id=next_run_id,
        )
        return TestChatControlOperationAccepted(
            operation_id=operation_id,
        ).model_dump(mode="json")

    response_data = await _execute_test_chat_write(
        session,
        principal=principal,
        operation=f"agents.test_chat.{action_name}:{test_session_id}",
        idempotency_key=idempotency_key,
        request_data={
            "project_id": str(project_id),
            "test_session_id": str(test_session_id),
            "action": action_name,
        },
        action=action,
    )
    return TestChatControlOperationAccepted.model_validate(response_data)


@router.post(
    "/{test_session_id}/restart",
    response_model=TestChatControlOperationAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Начать новый изолированный тестовый чат",
    description=(
        "Запускает новый прогон изолированного тест-чата с новым `run_id`. "
        "Вход: `project_id` и `test_session_id` в пути, Bearer JWT с правом "
        "`MANAGE` и заголовок `Idempotency-Key`; тело не требуется. Возвращает "
        "HTTP 202 с `status: accepted` и `operation_id`. Операция отклоняется "
        "с 409, если сессия на паузе или уже выполняется другая операция."
    ),
)
async def restart_test_chat(
    project_id: UUID,
    test_session_id: UUID,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> TestChatControlOperationAccepted:
    return await _control_test_chat(
        project_id=project_id,
        test_session_id=test_session_id,
        action_name="restart",
        principal=principal,
        session=session,
        idempotency_key=idempotency_key,
    )


@router.post(
    "/{test_session_id}/pause",
    response_model=TestChatControlOperationAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Приостановить изолированный тестовый чат",
    description=(
        "Ставит изолированный тест-чат на паузу через фоновую операцию. Вход: "
        "`project_id` и `test_session_id` в пути, Bearer JWT с правом `MANAGE` "
        "и заголовок `Idempotency-Key`; тело не требуется. Возвращает HTTP 202 "
        "с `status: accepted` и `operation_id`; итог операции можно проверить "
        "через API статуса операций."
    ),
)
async def pause_test_chat(
    project_id: UUID,
    test_session_id: UUID,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> TestChatControlOperationAccepted:
    return await _control_test_chat(
        project_id=project_id,
        test_session_id=test_session_id,
        action_name="pause",
        principal=principal,
        session=session,
        idempotency_key=idempotency_key,
    )


@router.post(
    "/{test_session_id}/resume",
    response_model=TestChatControlOperationAccepted,
    status_code=status.HTTP_202_ACCEPTED,
    summary="Возобновить изолированный тестовый чат",
    description=(
        "Снимает паузу с изолированного тест-чата через фоновую операцию. "
        "Вход: `project_id` и `test_session_id` в пути, Bearer JWT с правом "
        "`MANAGE` и заголовок `Idempotency-Key`; тело не требуется. Возвращает "
        "HTTP 202 с `status: accepted` и `operation_id`; итог операции можно "
        "проверить через API статуса операций."
    ),
)
async def resume_test_chat(
    project_id: UUID,
    test_session_id: UUID,
    principal: AgentWriter,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> TestChatControlOperationAccepted:
    return await _control_test_chat(
        project_id=project_id,
        test_session_id=test_session_id,
        action_name="resume",
        principal=principal,
        session=session,
        idempotency_key=idempotency_key,
    )
