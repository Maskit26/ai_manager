from collections.abc import Collection
from dataclasses import dataclass, field
from decimal import Decimal
from typing import Protocol

from ai_seller_core.dialog.safety_policy import SERVER_SAFETY_INSTRUCTIONS
from ai_seller_core.persistence.safe_json import (
    contains_protected_customer_data,
    project_ai_data,
    project_ai_history,
    project_ai_variables,
    redact_sensitive_data,
)


@dataclass(frozen=True)
class InboundMessage:
    project_id: str
    session_id: str
    text: str
    correlation_id: str
    history: tuple[dict[str, object], ...] = ()
    active_scenario_id: str | None = None
    active_node_id: str | None = None
    variables: dict[str, object] = field(default_factory=dict)
    project_currency: str | None = None
    dialog_settings: dict[str, object] = field(default_factory=dict)
    customer_collection_ready: bool = False
    customer_collection_skipped: bool = False


@dataclass(frozen=True)
class LLMUsage:
    input_tokens: int | None
    output_tokens: int | None
    dancoin_cost: Decimal | None


def aggregate_llm_usage(usages: Collection[LLMUsage]) -> LLMUsage | None:
    items = tuple(usages)
    if not items:
        return None

    input_tokens = [usage.input_tokens for usage in items]
    output_tokens = [usage.output_tokens for usage in items]
    costs = [usage.dancoin_cost for usage in items]
    return LLMUsage(
        input_tokens=(
            sum(value for value in input_tokens if value is not None)
            if all(value is not None for value in input_tokens)
            else None
        ),
        output_tokens=(
            sum(value for value in output_tokens if value is not None)
            if all(value is not None for value in output_tokens)
            else None
        ),
        dancoin_cost=(
            sum(
                (value for value in costs if value is not None),
                start=Decimal("0"),
            )
            if all(value is not None for value in costs)
            else None
        ),
    )


@dataclass(frozen=True)
class DialogRuntimeResult:
    outbound_texts: tuple[str, ...] = ()
    handoff_reason: str | None = None
    stage_complete: bool | None = None
    active_scenario_id: str | None = None
    active_node_id: str | None = None
    variable_updates: tuple["DialogVariableUpdate", ...] = ()
    llm_usage: LLMUsage | None = None


@dataclass(frozen=True)
class DialogVariableUpdate:
    key: str
    value_type: str
    value: object
    source_scenario_id: str
    source_node_id: str


@dataclass(frozen=True)
class ToolCall:
    name: str
    arguments: dict[str, object]
    call_id: str


@dataclass(frozen=True)
class ModelTurn:
    text: str | None
    tool_calls: tuple[ToolCall, ...] = ()
    input_tokens: int | None = None
    output_tokens: int | None = None
    functions_state_id: str | None = None


class LLMProvider(Protocol):
    async def generate(
        self,
        *,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
        response_format: dict[str, object] | None = None,
    ) -> ModelTurn: ...


class ToolExecutor(Protocol):
    def available_tools(
        self,
        *,
        project_id: str,
        allowed_names: Collection[str] | None = None,
    ) -> list[dict[str, object]]: ...

    async def execute(
        self,
        *,
        project_id: str,
        session_id: str,
        call: ToolCall,
        allowed_names: Collection[str] | None = None,
    ) -> dict[str, object]: ...


class MessageSanitizer(Protocol):
    def sanitize(self, text: str) -> str | None: ...


class DialogRuntime:
    def __init__(
        self,
        *,
        provider: LLMProvider,
        tools: ToolExecutor,
        sanitizer: MessageSanitizer,
        max_tool_rounds: int = 4,
    ) -> None:
        self.provider = provider
        self.tools = tools
        self.sanitizer = sanitizer
        self.max_tool_rounds = max_tool_rounds

    async def respond(self, message: InboundMessage) -> str | DialogRuntimeResult:
        cleaned_text = self.sanitizer.sanitize(message.text)
        if cleaned_text is None:
            raise ValueError("Message could not be sanitized; do not send it to the LLM")

        safe_message = redact_sensitive_data(cleaned_text, mask_personal_data=True)
        safe_history: list[dict[str, object]] = []
        for item in project_ai_history(message.history):
            redacted = redact_sensitive_data(item, mask_personal_data=True)
            if not isinstance(redacted, dict):
                raise ValueError("Dialog history must contain message objects")
            safe_history.append(redacted)
        if not isinstance(safe_message, str):
            raise ValueError("Sanitized dialog message must be a string")
        model_messages = [
            {"role": "system", "content": SERVER_SAFETY_INSTRUCTIONS},
            *safe_history,
            {"role": "user", "content": safe_message},
        ]
        available_tools = self.tools.available_tools(project_id=message.project_id)
        for round_number in range(self.max_tool_rounds + 1):
            turn = await self.provider.generate(
                messages=model_messages,
                tools=available_tools,
            )
            if not turn.tool_calls:
                if turn.text is None:
                    raise RuntimeError("LLM returned neither text nor tool calls")
                return turn.text

            if round_number == self.max_tool_rounds:
                raise RuntimeError("LLM exceeded the configured tool-call round limit")
            model_messages.append(
                {
                    "role": "assistant",
                    "tool_calls": [
                        {
                            "id": call.call_id,
                            "name": call.name,
                            "arguments": project_ai_variables(call.arguments),
                        }
                        for call in turn.tool_calls
                    ],
                }
            )
            for call in turn.tool_calls:
                result = (
                    {"outcome": "unavailable", "error_code": "tool_not_permitted"}
                    if contains_protected_customer_data(call.arguments)
                    else await self.tools.execute(
                        project_id=message.project_id,
                        session_id=message.session_id,
                        call=call,
                    )
                )
                safe_result = redact_sensitive_data(
                    project_ai_data(result),
                    mask_personal_data=True,
                )
                if not isinstance(safe_result, dict):
                    raise RuntimeError("Tool result must be an object")
                model_messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": call.call_id,
                        "content": safe_result,
                    }
                )
        raise RuntimeError("Dialog runtime exited without a model response")
