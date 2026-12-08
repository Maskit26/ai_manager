from dataclasses import dataclass, field
from typing import Protocol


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


@dataclass(frozen=True)
class DialogRuntimeResult:
    outbound_texts: tuple[str, ...] = ()
    handoff_reason: str | None = None
    stage_complete: bool | None = None
    active_scenario_id: str | None = None
    active_node_id: str | None = None
    variable_updates: tuple["DialogVariableUpdate", ...] = ()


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


class LLMProvider(Protocol):
    async def generate(
        self,
        *,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
    ) -> ModelTurn: ...


class ToolExecutor(Protocol):
    def available_tools(self, *, project_id: str) -> list[dict[str, object]]: ...

    async def execute(
        self, *, project_id: str, session_id: str, call: ToolCall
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

        model_messages: list[dict[str, object]] = [
            *message.history,
            {"role": "user", "content": cleaned_text},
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
                            "arguments": call.arguments,
                        }
                        for call in turn.tool_calls
                    ],
                }
            )
            for call in turn.tool_calls:
                result = await self.tools.execute(
                    project_id=message.project_id,
                    session_id=message.session_id,
                    call=call,
                )
                model_messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": call.call_id,
                        "content": result,
                    }
                )
        raise RuntimeError("Dialog runtime exited without a model response")
