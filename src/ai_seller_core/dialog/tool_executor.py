from __future__ import annotations

import asyncio
import json
from collections.abc import Awaitable, Callable, Collection
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Protocol

from pydantic import BaseModel, ConfigDict, ValidationError
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ai_seller_core.dialog.runtime import ToolCall
from ai_seller_core.persistence.application_models import ToolExecution
from ai_seller_core.persistence.safe_json import (
    contains_protected_customer_data,
    project_ai_data,
    project_ai_variables,
    redact_sensitive_data,
)


class ToolExecutionError(RuntimeError):
    pass


class ToolConfigurationError(ToolExecutionError):
    pass


class ToolArgumentError(ToolExecutionError):
    pass


class StrictToolArguments(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


@dataclass(frozen=True)
class ToolContext:
    project_id: str
    session_id: str
    call_id: str = ""


async def require_project_tool_session(session, context):
    from ai_seller_core.persistence.models import Account, AgentTestSession, DialogSession, Project

    project = await session.scalar(
        select(Project)
        .join(Account, Account.id == Project.account_id)
        .where(
            Project.id == context.project_id,
            Project.status == "active",
            Account.status == "active",
        )
    )
    dialog = await session.scalar(
        select(DialogSession.id).where(
            DialogSession.project_id == context.project_id,
            DialogSession.id == context.session_id,
            DialogSession.state == "active",
        )
    )
    test = (
        await session.scalar(
            select(AgentTestSession.id).where(
                AgentTestSession.project_id == context.project_id,
                AgentTestSession.id == context.session_id,
                AgentTestSession.is_paused.is_(False),
            )
        )
        if dialog is None
        else None
    )
    if project is None or (dialog is None and test is None):
        raise ToolExecutionError("Project tool session scope is invalid")
    return project


ToolHandler = Callable[[ToolContext, dict[str, object]], Awaitable[dict[str, object]]]


@dataclass(frozen=True)
class ToolDefinition:
    name: str
    description: str
    arguments_model: type[BaseModel]
    handler: ToolHandler
    timeout_seconds: float = 10.0
    max_result_bytes: int = 16_384
    is_available: Callable[[str], bool] = lambda project_id: True
    readiness: Callable[[ToolContext], Awaitable[bool]] | None = None
    on_unavailable: ToolHandler | None = None
    validate_reference: ToolHandler | None = None

    def __post_init__(self) -> None:
        if not self.name.strip():
            raise ToolConfigurationError("Tool name must not be blank")
        if not self.description.strip():
            raise ToolConfigurationError(f"Tool {self.name!r} description must not be blank")
        if self.arguments_model.model_config.get("extra") != "forbid":
            raise ToolConfigurationError(
                f"Tool {self.name!r} argument model must forbid unknown fields"
            )
        if self.timeout_seconds <= 0:
            raise ToolConfigurationError(f"Tool {self.name!r} timeout must be positive")
        if self.max_result_bytes <= 0:
            raise ToolConfigurationError(f"Tool {self.name!r} result limit must be positive")

    def provider_schema(self) -> dict[str, object]:
        return {
            "type": "function",
            "function": {
                "name": self.name,
                "description": self.description,
                "parameters": self.arguments_model.model_json_schema(),
            },
        }

    def editor_schema(self) -> dict[str, object]:
        return {
            "id": self.name,
            "name": self.name,
            "description": self.description,
            "arguments": self.arguments_model.model_json_schema(),
            "timeout_seconds": self.timeout_seconds,
            "max_result_bytes": self.max_result_bytes,
        }


class ToolRegistry:
    def __init__(self) -> None:
        self._definitions: dict[str, ToolDefinition] = {}

    def register(self, definition: ToolDefinition) -> None:
        if definition.name in self._definitions:
            raise ToolConfigurationError(f"Tool {definition.name!r} is already registered")
        self._definitions[definition.name] = definition

    def get(
        self,
        name: str,
        *,
        project_id: str,
        allowed_names: Collection[str] | None = None,
    ) -> ToolDefinition:
        definition = self._definitions.get(name)
        if definition is None:
            raise ToolExecutionError(f"Unknown tool {name!r}")
        if not definition.is_available(project_id):
            raise ToolExecutionError(f"Tool {name!r} is not available for this project")
        if allowed_names is not None and name not in allowed_names:
            raise ToolExecutionError(f"Tool {name!r} is not allowed for this node")
        return definition

    def available_tools(
        self,
        *,
        project_id: str,
        allowed_names: Collection[str] | None = None,
    ) -> list[dict[str, object]]:
        if allowed_names is not None:
            unknown = set(allowed_names) - set(self._definitions)
            if unknown:
                raise ToolConfigurationError(
                    f"Scenario references unknown tool(s): {sorted(unknown)}"
                )
        return [
            definition.provider_schema()
            for definition in self._definitions.values()
            if definition.is_available(project_id)
            and (allowed_names is None or definition.name in allowed_names)
        ]

    def editor_catalog(self, *, project_id: str | None = None) -> list[dict[str, object]]:
        return [
            definition.editor_schema()
            for definition in self._definitions.values()
            if project_id is None or definition.is_available(project_id)
        ]


@dataclass(frozen=True)
class ToolAuditRecord:
    project_id: str
    session_id: str
    tool_name: str
    status: str
    arguments: dict[str, object]
    result: dict[str, object] | None
    error_code: str | None
    started_at: datetime
    completed_at: datetime


class ToolAuditSink(Protocol):
    async def persist(self, record: ToolAuditRecord) -> None: ...


class DatabaseToolAuditSink:
    def __init__(self, session_factory: async_sessionmaker[AsyncSession]) -> None:
        self._session_factory = session_factory

    async def persist(self, record: ToolAuditRecord) -> None:
        async with self._session_factory() as session, session.begin():
            from ai_seller_core.persistence.models import (
                AgentTestSession,
                AuditLog,
                DialogSession,
                Project,
            )

            dialog = await session.scalar(
                select(DialogSession.id).where(
                    DialogSession.project_id == record.project_id,
                    DialogSession.id == record.session_id,
                )
            )
            if dialog is None:
                test = await session.scalar(
                    select(AgentTestSession.id).where(
                        AgentTestSession.project_id == record.project_id,
                        AgentTestSession.id == record.session_id,
                    )
                )
                project = await session.get(Project, record.project_id)
                if project is not None:
                    session.add(
                        AuditLog(
                            account_id=project.account_id,
                            project_id=project.id,
                            system_actor="tool_runtime",
                            action="tool.runtime.executed",
                            entity_type="agent_test_session" if test else "invalid_tool_scope",
                            entity_id=record.session_id[:100],
                            diff={
                                "tool_name": record.tool_name[:128],
                                "status": record.status,
                                "error_code": record.error_code or "",
                            },
                        )
                    )
                return
            session.add(
                ToolExecution(
                    project_id=record.project_id,
                    session_id=record.session_id,
                    tool_name=record.tool_name,
                    status=record.status,
                    arguments=redact_sensitive_data(
                        project_ai_variables(record.arguments), mask_personal_data=True
                    ),
                    result=redact_sensitive_data(
                        project_ai_data(record.result),
                        mask_personal_data=True,
                        preserve_commercial_numbers=True,
                    ),
                    error_code=record.error_code,
                    started_at=record.started_at,
                    completed_at=record.completed_at,
                )
            )


class RegisteredToolExecutor:
    def __init__(
        self,
        registry: ToolRegistry,
        *,
        audit_sink: ToolAuditSink,
        max_argument_bytes: int = 16_384,
    ) -> None:
        if max_argument_bytes <= 0:
            raise ValueError("max_argument_bytes must be positive")
        self._registry = registry
        self._audit_sink = audit_sink
        self._max_argument_bytes = max_argument_bytes

    def available_tools(
        self,
        *,
        project_id: str,
        allowed_names: Collection[str] | None = None,
    ) -> list[dict[str, object]]:
        return self._registry.available_tools(
            project_id=project_id,
            allowed_names=allowed_names,
        )

    async def prepare_tools(
        self,
        *,
        project_id: str,
        session_id: str,
        allowed_names: Collection[str] | None = None,
    ) -> list[dict[str, object]]:
        candidates = self.available_tools(project_id=project_id, allowed_names=allowed_names)
        context = ToolContext(project_id=project_id, session_id=session_id)
        readiness = {}
        result = []
        for schema in candidates:
            definition = self._registry.get(
                schema["function"]["name"],
                project_id=project_id,
                allowed_names=allowed_names,
            )
            check = definition.readiness
            if check is not None:
                key = id(check)
                if key not in readiness:
                    readiness[key] = (
                        await asyncio.wait_for(
                            check(context),
                            timeout=definition.timeout_seconds,
                        )
                        is True
                    )
                if not readiness[key]:
                    continue
            result.append(schema)
        return result

    async def validate_sources(
        self,
        *,
        project_id: str,
        session_id: str,
        references: list[dict[str, object]],
        allowed_names: Collection[str],
    ) -> list[dict[str, object]] | None:
        context = ToolContext(project_id=project_id, session_id=session_id)
        verified = []
        for reference in references:
            try:
                definition = self._registry.get(
                    reference["tool_name"], project_id=project_id, allowed_names=allowed_names
                )
                if definition.validate_reference is None:
                    return None
                value = await asyncio.wait_for(
                    definition.validate_reference(context, reference),
                    timeout=definition.timeout_seconds,
                )
                if not value:
                    return None
                verified.append(value)
            except Exception:
                # Source checks fail closed; raw database/provider errors stay out of responses.
                return None
        return verified

    async def execute(
        self,
        *,
        project_id: str,
        session_id: str,
        call: ToolCall,
        allowed_names: Collection[str] | None = None,
    ) -> dict[str, object]:
        started_at = datetime.now(UTC)
        validated_arguments: dict[str, object] = {}
        try:
            if contains_protected_customer_data(call.arguments):
                raise ToolArgumentError("Customer contact and consent arguments are forbidden")
            if _json_size(call.arguments) > self._max_argument_bytes:
                raise ToolArgumentError("Tool arguments exceed the configured size limit")
            definition = self._registry.get(
                call.name,
                project_id=project_id,
                allowed_names=allowed_names,
            )
            try:
                validated = definition.arguments_model.model_validate(
                    call.arguments,
                    strict=True,
                )
            except ValidationError as exc:
                raise ToolArgumentError(
                    f"Invalid arguments for tool {call.name!r}: {exc.error_count()} error(s)"
                ) from None
            validated_arguments = validated.model_dump(mode="json")
            context = ToolContext(
                project_id=project_id, session_id=session_id, call_id=call.call_id
            )
            ready = (
                await asyncio.wait_for(
                    definition.readiness(context),
                    timeout=definition.timeout_seconds,
                )
                if definition.readiness is not None
                else True
            )
            handler = definition.handler if ready is True else definition.on_unavailable
            if handler is None:
                result = {"outcome": "unavailable", "error_code": "tool_not_ready"}
            else:
                from ai_seller_core.dialog.retrieval import RetrievalBudgetExceeded, retrieval_call

                async with retrieval_call(context, call.name, validated_arguments) as blocked:
                    try:
                        result = (
                            blocked
                            if blocked is not None
                            else await asyncio.wait_for(
                                handler(context, validated_arguments),
                                timeout=definition.timeout_seconds,
                            )
                        )
                    except RetrievalBudgetExceeded as exc:
                        result = {"outcome": "unavailable", "error_code": exc.code}
            if not isinstance(result, dict):
                raise ToolExecutionError(f"Tool {call.name!r} returned a non-object result")
            result = project_ai_data(result)
            if _json_size(result) > definition.max_result_bytes:
                raise ToolExecutionError(
                    f"Tool {call.name!r} result exceeds the configured size limit"
                )
        except Exception as exc:
            await self._audit_sink.persist(
                ToolAuditRecord(
                    project_id=project_id,
                    session_id=session_id,
                    tool_name=call.name,
                    status="failed",
                    arguments=project_ai_variables(validated_arguments or call.arguments),
                    result=None,
                    error_code=type(exc).__name__,
                    started_at=started_at,
                    completed_at=datetime.now(UTC),
                )
            )
            raise

        await self._audit_sink.persist(
            ToolAuditRecord(
                project_id=project_id,
                session_id=session_id,
                tool_name=call.name,
                status="completed",
                arguments=validated_arguments,
                result=result,
                error_code=None,
                started_at=started_at,
                completed_at=datetime.now(UTC),
            )
        )
        return result


def _json_size(value: Any) -> int:
    try:
        return len(json.dumps(value, ensure_ascii=False, separators=(",", ":")).encode())
    except (TypeError, ValueError) as exc:
        raise ToolExecutionError("Tool data must be JSON serializable") from exc


DEFAULT_TOOL_REGISTRY = ToolRegistry()
