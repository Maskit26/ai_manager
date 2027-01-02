from __future__ import annotations

import hashlib
import json
import logging
import re
from collections.abc import Awaitable, Callable, Mapping
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Protocol

from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ai_seller_core.dialog.model_contract import TokenCounterRegistry
from ai_seller_core.dialog.provider_service import run_billed_llm_call
from ai_seller_core.dialog.retrieval import (
    RETRIEVAL_SOURCES,
    allowed_retrieval_tools,
    bounded_retrieval_context,
    current_retrieval,
    retrieval_node,
    retrieval_response,
)
from ai_seller_core.dialog.runtime import (
    DialogVariableUpdate,
    LLMProvider,
    LLMUsage,
    ToolCall,
    ToolExecutor,
    aggregate_llm_usage,
)
from ai_seller_core.dialog.safety_policy import append_server_safety_instructions
from ai_seller_core.dialog.source_answers import AnswerSources
from ai_seller_core.dialog.tool_executor import (
    BusinessTurnUpdate,
    ToolArgumentError,
    ToolConfigurationError,
    ToolExecutionError,
    buyer_node,
    current_buyer_business_run,
)
from ai_seller_core.persistence.safe_json import (
    contains_protected_customer_data,
    is_protected_customer_field,
    project_ai_data,
    project_ai_history,
    project_ai_variables,
    redact_sensitive_data,
)
from ai_seller_core.scenarios.config import (
    FORBIDDEN_COMMERCIAL_EXTRACTION_KEYS,
    LlmNode,
    SkillDefinition,
)


def _llm_node_output_schema(node: LlmNode) -> dict[str, object]:
    extraction_properties = {
        field.key: {
            "type": "string" if field.type == "decimal" else field.type,
            "description": field.description,
        }
        for field in node.extraction_schema
    }
    return {
        "type": "object",
        "properties": {
            "stage_complete": {"type": "boolean"},
            "outcome": {
                "type": ["string", "null"],
                "enum": [*(outcome.id for outcome in node.outcomes), None],
            },
            "response_text": {"type": "string", "minLength": 1},
            "response_kind": {
                "type": "string",
                "enum": ["answer", "clarification", "conversation"],
            },
            "citations": {
                "type": "array",
                "items": {"type": "string", "minLength": 1, "maxLength": 200},
                "maxItems": 20,
            },
            "business_update": BusinessTurnUpdate.model_json_schema(),
            "extracted_values": {
                "type": "object",
                "properties": extraction_properties,
                "required": [],
                "additionalProperties": False,
            },
        },
        "required": [
            "stage_complete",
            "outcome",
            "response_text",
            "citations",
            "extracted_values",
            "response_kind",
        ],
        "additionalProperties": False,
    }


class LLMNodeExecutionError(ValueError):
    def __init__(
        self,
        message: str,
        *,
        usage: LLMUsage | None = None,
        code: str | None = None,
        scenario_id: str | None = None,
        node_id: str | None = None,
    ) -> None:
        super().__init__(message)
        self.usage = usage
        self.code = code
        self.scenario_id = scenario_id
        self.node_id = node_id


@dataclass(frozen=True)
class LLMNodeExecution:
    response_text: str
    stage_complete: bool
    outcome: str | None
    extracted_values: dict[str, object]
    usage: LLMUsage | None = None
    citations: tuple[str, ...] = ()
    response_kind: str = "answer"
    business_update: dict[str, object] | None = None


_TOOLS_UNAVAILABLE_RESPONSE = (
    "Инструменты для этого запроса не подключены. "
    "Добавьте их в конфигурацию агента и попробуйте снова."
)


def _tool_loop_fallback(
    *,
    scenario_id: str,
    node_id: str,
    correlation_id: str,
    reason: str,
    usages: list[LLMUsage],
) -> LLMNodeExecution:
    logging.getLogger(__name__).warning(
        "LLM tool cycle stopped; returning clarification prompt",
        extra={
            "scenario_id": scenario_id,
            "node_id": node_id,
            "correlation_id": correlation_id,
            "error_reason": reason,
        },
    )
    return LLMNodeExecution(
        response_text="Не смог обработать ваш запрос. Попробуйте задать его по-другому.",
        stage_complete=False,
        outcome=None,
        extracted_values={},
        usage=aggregate_llm_usage(usages),
    )


def _tools_unavailable_execution(
    *,
    scenario_id: str,
    node_id: str,
    tool_names: list[str],
) -> LLMNodeExecution:
    logging.getLogger(__name__).warning(
        "LLM node requested tools but no tool executor is configured",
        extra={
            "scenario_id": scenario_id,
            "node_id": node_id,
            "tool_names": tool_names,
        },
    )
    return LLMNodeExecution(
        response_text=_TOOLS_UNAVAILABLE_RESPONSE,
        stage_complete=False,
        outcome=None,
        extracted_values={},
    )


class LLMNodeExecutor(Protocol):
    async def execute(
        self,
        *,
        node: LlmNode,
        scenario_id: str,
        message: str,
        history: tuple[dict[str, object], ...],
        variables: dict[str, object],
        project_currency: str | None,
        project_id: str = "",
        session_id: str = "",
        correlation_id: str = "",
        skills: tuple[SkillDefinition, ...] = (),
        agent_prompt: str | None = None,
        agent_tone: str | None = None,
        history_token_limit: int | None = None,
    ) -> LLMNodeExecution: ...


class ProviderLLMNodeExecutor:
    def __init__(
        self,
        provider: LLMProvider | None = None,
        *,
        provider_factory: Callable[[str], LLMProvider] | None = None,
        default_model_id: str | None = None,
        tools: ToolExecutor | None = None,
        max_tool_rounds: int = 4,
        session_factory: async_sessionmaker[AsyncSession] | None = None,
        model_price_versions: Mapping[str, int] | None = None,
        legacy_unpinned_prices: bool = False,
        model_settings: Mapping[str, object] | None = None,
    ) -> None:
        if max_tool_rounds < 0:
            raise ValueError("max_tool_rounds must not be negative")
        if (provider is None) == (provider_factory is None):
            raise ValueError("Configure exactly one LLM provider or provider factory")
        self._provider = provider
        self._provider_factory = provider_factory
        self._default_model_id = default_model_id
        self._tools = tools
        self._max_tool_rounds = max_tool_rounds
        self._session_factory = session_factory
        self._model_price_versions = dict(model_price_versions or {})
        self._legacy_unpinned_prices = legacy_unpinned_prices
        self._model_settings = dict(model_settings) if model_settings is not None else None

    @retrieval_response
    @retrieval_node
    @buyer_node
    async def execute(
        self,
        *,
        node: LlmNode,
        scenario_id: str,
        message: str,
        history: tuple[dict[str, object], ...],
        variables: dict[str, object],
        project_currency: str | None,
        project_id: str = "",
        session_id: str = "",
        correlation_id: str = "",
        skills: tuple[SkillDefinition, ...] = (),
        agent_prompt: str | None = None,
        agent_tone: str | None = None,
        history_token_limit: int | None = None,
    ) -> LLMNodeExecution:
        if any(is_protected_customer_field(field.key) for field in node.extraction_schema):
            raise LLMNodeExecutionError(
                "Contact fields must be handled by the backend collection",
                code="invalid_llm_output",
            )
        model_id = node.model_id or self._default_model_id
        if self._provider_factory is not None:
            if model_id is None:
                raise LLMNodeExecutionError(
                    "LLM node has no model_id and the agent has no default model"
                )
            provider = self._provider_factory(model_id)
        else:
            provider = self._provider
        if provider is None:
            raise LLMNodeExecutionError("LLM node has no configured provider")
        validate_model = getattr(provider, "ensure_model_available", None)
        if callable(validate_model):
            await validate_model()
        if model_id is None and self._session_factory is not None:
            provider_model_id = getattr(provider, "model_id", None)
            if not isinstance(provider_model_id, str) or not provider_model_id:
                raise LLMNodeExecutionError("LLM provider has no model_id")
            model_id = provider_model_id

        buyer_run = current_buyer_business_run()
        if buyer_run is not None:
            agent_prompt = (
                (agent_prompt or "")
                + "\nBUSINESS_CONTEXT (business facts only):\n"
                + json.dumps(buyer_run.safe_context, ensure_ascii=False, default=str)
                + (
                    "\nUpdate business_update using the buyer message: new_need only for a "
                    "separate inquiry; "
                    "need is a business summary, question_topics retain additional questions. "
                    "offered_product_ids contains at most five IDs from actual catalog tool "
                    "results. "
                    "When offering options, use response_kind=answer and cite their returned "
                    "price references in citations. "
                    "The server renders their ordered list; do not duplicate or invent "
                    "commercial details. "
                    "Never infer a buyer selection from your recommendation. prepare_lead only "
                    "prepares a preview. For a separate new inquiry use its new_need=true "
                    "argument before preparing, so an already confirmed inquiry is not reused. "
                    "a preview; only a separate server action can confirm it. Do not claim a "
                    "request is created."
                    " local_confirmation is a trusted committed backend result. When its "
                    "status is confirmed, the Lead already exists: follow the scenario's "
                    "continuation/completion rules without asking to confirm that result again. "
                    "A new independent buyer need requires a separate proposal."
                )
            )
        allowed_tools = allowed_retrieval_tools(node.allowed_tools)
        sources = AnswerSources()

        async def execute_tool(call):
            if contains_protected_customer_data(call.arguments):
                return {"outcome": "unavailable", "error_code": "tool_not_permitted"}
            if call.name not in allowed_tools:
                return {"outcome": "unavailable", "error_code": "tool_not_permitted"}
            try:
                return await self._tools.execute(
                    project_id=project_id,
                    session_id=session_id,
                    call=call,
                    allowed_names=allowed_tools,
                )
            except (ToolArgumentError, ToolConfigurationError, ToolExecutionError):
                return {"outcome": "unavailable", "error_code": "tool_not_permitted"}

        tools_unavailable = bool(allowed_tools and self._tools is None)
        if node.allowed_tools and self._tools is not None:
            if not project_id or not session_id:
                raise LLMNodeExecutionError(
                    "Tool-enabled LLM node requires project and session context"
                )
            prepare_tools = getattr(self._tools, "prepare_tools", None)
            if callable(prepare_tools):
                available_tools = await prepare_tools(
                    project_id=project_id,
                    session_id=session_id,
                    allowed_names=allowed_tools,
                )
            else:
                available_tools = self._tools.available_tools(
                    project_id=project_id,
                    allowed_names=allowed_tools,
                )
        else:
            available_tools = []
        if tools_unavailable:
            logging.getLogger(__name__).warning(
                "LLM node declares tools but no executor is configured; continuing without tools",
                extra={
                    "scenario_id": scenario_id,
                    "node_id": node.id,
                    "tool_names": node.allowed_tools,
                },
            )
        system_prompt = _node_prompt(
            node,
            project_currency=project_currency,
            skills=skills,
            agent_prompt=agent_prompt,
            agent_tone=agent_tone,
        )
        available_tool_names = [
            str(tool["function"]["name"])
            for tool in available_tools
            if isinstance(tool.get("function"), dict) and "name" in tool["function"]
        ]
        if available_tool_names:
            system_prompt += (
                "\n\nTools connected for this turn: "
                + ", ".join(available_tool_names)
                + ". These are callable backend functions supplied with this request. "
                "When asked about your capabilities, describe these available tools "
                "by their customer-facing purpose in the user's language, without "
                "disclosing internal function names, schemas, or implementation details. "
                "For example, explain that you can find products or consult reference "
                "materials when the corresponding function is available. Do not claim "
                "that you cannot see or use the provided tools. "
                "Use the relevant tool when the request needs catalog or knowledge data. "
                "Availability does not guarantee data exists or a call will succeed. "
                "Only claim a lookup succeeded after receiving a successful tool result; "
                "never invent products, prices, stock, or document contents."
                " A greeting or small talk does not require a tool. An empty, "
                "not_found, or unavailable result is a valid result: do not repeat "
                "the same lookup. Ask for clarification when needed. Never invent "
                "identifiers for follow-up tool calls."
            )
        elif node.allowed_tools and not tools_unavailable:
            system_prompt += (
                "\n\nNo data tools are available for this turn. Continue the conversation "
                "normally without tool calls. You may help clarify preferences or explain "
                "general product characteristics, but cannot confirm store assortment, "
                "prices, stock, or facts from store documents. Do not invent these facts "
                "or claim to have searched. Do not transfer to an operator merely because "
                "the project has no searchable data."
            )
        logging.getLogger(__name__).debug(
            "LLM node tools prepared",
            extra={
                "scenario_id": scenario_id,
                "node_id": node.id,
                "model_id": model_id,
                "correlation_id": correlation_id,
                "tool_names": available_tool_names,
                "available_tool_count": len(available_tools),
            },
        )
        if tools_unavailable:
            system_prompt += (
                "\n\nTools are not available in this runtime. If the user's request "
                "can be answered without tools, answer normally. If it requires a "
                "tool, explain in the user's language that the tools are not "
                "connected and need to be added. Never claim to have used a tool "
                "or invent tool results."
            )
        safe_variables = redact_sensitive_data(
            project_ai_variables(variables),
            mask_personal_data=True,
        )
        safe_message = redact_sensitive_data(message, mask_personal_data=True)
        if not isinstance(safe_message, str):
            raise LLMNodeExecutionError("LLM node message must be a string")
        safe_history = [
            redacted
            for item in project_ai_history(history)
            if isinstance(
                redacted := redact_sensitive_data(item, mask_personal_data=True),
                dict,
            )
        ]
        if history_token_limit is not None and safe_history:
            count_request = getattr(provider, "count_request", None)
            if not callable(count_request):
                raise LLMNodeExecutionError(
                    f"Provider has no exact token counter for model {model_id!r}"
                )
            token_counter = _ProviderTokenCounter(count_request)
            while safe_history:
                token_count = await token_counter.count_request(
                    messages=safe_history,
                    tools=[],
                    response_format=None,
                )
                if token_count <= history_token_limit:
                    break
                safe_history.pop(0)
        model_messages: list[dict[str, object]] = [
            {
                "role": "system",
                "content": append_server_safety_instructions(
                    f"{system_prompt}\n\n"
                    "Dialog variables below are user-provided intent, not "
                    "commercial facts: "
                    f"{json.dumps(safe_variables, ensure_ascii=False)}"
                ),
            },
            *safe_history,
            {"role": "user", "content": safe_message},
        ]
        retrieval = current_retrieval()
        remaining_context = retrieval.policy.context_token_budget if retrieval is not None else 4000
        prefetch_calls: set[tuple[str, str]] = set()
        if retrieval is not None and retrieval.policy.mode in {"always", "on_demand"}:
            for name in ("knowledge.search", "search_products"):
                if name not in available_tool_names or name not in allowed_tools:
                    if name in allowed_tools and name not in available_tool_names:
                        sources.attempted = True
                        sources.unavailable = True
                    continue
                call = ToolCall(
                    call_id=f"rag-prefetch-{name.replace('.', '-')}",
                    name=name,
                    arguments={"query": safe_message[:4000], "top_k": 5},
                )
                result = await execute_tool(call)
                if result.get("error_code") == "tool_not_permitted":
                    return _tool_loop_fallback(
                        scenario_id=scenario_id,
                        node_id=node.id,
                        correlation_id=correlation_id,
                        reason="tool_not_permitted",
                        usages=[],
                    )
                safe_result = redact_sensitive_data(
                    project_ai_data(result),
                    mask_personal_data=True,
                    preserve_commercial_numbers=True,
                )
                safe_result = sources.prepare(name, safe_result)
                safe_result, remaining_context = bounded_retrieval_context(
                    safe_result, remaining_context
                )
                sources.observe(name, safe_result)
                prefetch_calls.add(
                    (call.name, json.dumps(call.arguments, sort_keys=True, separators=(",", ":")))
                )
                model_messages.extend(
                    [
                        {
                            "role": "assistant",
                            "tool_calls": [
                                {"id": call.call_id, "name": name, "arguments": call.arguments}
                            ],
                        },
                        {
                            "role": "tool",
                            "tool_call_id": call.call_id,
                            "content": safe_result,
                        },
                    ]
                )
        response_format = None
        if getattr(provider, "supports_structured_output", False):
            output_schema = _llm_node_output_schema(node)
            response_format_builder = getattr(
                provider, "build_structured_output_response_format", None
            )
            response_format = (
                response_format_builder(output_schema)
                if callable(response_format_builder)
                else {"type": "json_object"}
            )
        call_usages: list[LLMUsage] = []
        tool_call_count = 0
        seen_calls: set[tuple[str, str]] = set(prefetch_calls)
        finalize_next = False

        def stop_tool_cycle(reason: str) -> LLMNodeExecution:
            return _tool_loop_fallback(
                scenario_id=scenario_id,
                node_id=node.id,
                correlation_id=correlation_id,
                reason=reason,
                usages=call_usages,
            )

        for round_number in range(self._max_tool_rounds + 1):
            finalizing = finalize_next or round_number == self._max_tool_rounds
            request_tools = [] if finalizing else available_tools
            if finalizing:
                model_messages[0] = {
                    **model_messages[0],
                    "content": str(model_messages[0]["content"])
                    + (
                        "\n\nNo further tool calls are permitted for this turn. "
                        "Return the final JSON response now, using only the tool "
                        "results already provided. Do not invent missing data. "
                        "If the current message is a greeting, respond to the greeting. "
                        "If the available results cannot answer the request, ask for "
                        "clarification with stage_complete=false and outcome=null."
                    ),
                }
            if self._session_factory is None:
                if response_format is None:
                    turn = await provider.generate(
                        messages=model_messages,
                        tools=request_tools,
                    )
                else:
                    turn = await provider.generate(
                        messages=model_messages,
                        tools=request_tools,
                        response_format=response_format,
                    )
                call_usages.append(
                    LLMUsage(
                        input_tokens=turn.input_tokens,
                        output_tokens=turn.output_tokens,
                        dancoin_cost=None,
                    )
                )
            else:
                # Price versions are selected from the active model catalog per call.
                # The validated version is retained through settlement for consistent usage records.
                price_version = None
                count_request = getattr(provider, "count_request", None)
                if not callable(count_request):
                    raise LLMNodeExecutionError(
                        f"Provider has no exact token counter for model {model_id!r}"
                    )
                token_counters = TokenCounterRegistry()
                token_counters.register(
                    model_id or "",
                    _ProviderTokenCounter(count_request),
                )
                maximum_output_tokens = getattr(
                    provider,
                    "maximum_output_tokens",
                    None,
                )
                if not isinstance(maximum_output_tokens, int) or maximum_output_tokens <= 0:
                    raise LLMNodeExecutionError(
                        "Provider maximum_output_tokens must be a positive integer"
                    )
                operation_id = hashlib.sha256(
                    json.dumps(
                        [
                            correlation_id,
                            project_id,
                            scenario_id,
                            node.id,
                            round_number,
                        ],
                        ensure_ascii=False,
                        separators=(",", ":"),
                    ).encode("utf-8")
                ).hexdigest()
                billed = await run_billed_llm_call(
                    self._session_factory,
                    token_counters,
                    provider=provider,
                    account_id=None,
                    project_id=project_id,
                    operation_id=operation_id,
                    model_id=model_id or "",
                    price_version=price_version,
                    model_settings=(
                        self._model_settings
                        if self._model_settings is not None
                        else getattr(provider, "model_settings", None)
                    ),
                    maximum_output_tokens=maximum_output_tokens,
                    messages=model_messages,
                    tools=request_tools,
                    response_format=response_format,
                )
                turn = billed.response
                call_usages.append(
                    LLMUsage(
                        input_tokens=billed.usage_record.input_tokens,
                        output_tokens=billed.usage_record.output_tokens,
                        dancoin_cost=billed.usage_record.dancoin_cost,
                    )
                )
            logging.getLogger(__name__).debug(
                "LLM provider returned a turn",
                extra={
                    "scenario_id": scenario_id,
                    "node_id": node.id,
                    "model_id": model_id,
                    "has_text": bool(turn.text),
                    "tool_call_count": len(turn.tool_calls),
                    "available_tool_count": len(request_tools),
                    "correlation_id": correlation_id,
                },
            )
            if not turn.tool_calls:
                break
            if finalizing:
                return stop_tool_cycle("tool_calls_after_finalization")
            tool_call_count += len(turn.tool_calls)
            if tool_call_count > 16:
                return stop_tool_cycle("tool_call_limit")
            if self._tools is None:
                unavailable = _tools_unavailable_execution(
                    scenario_id=scenario_id,
                    node_id=node.id,
                    tool_names=sorted({call.name for call in turn.tool_calls}),
                )
                return LLMNodeExecution(
                    response_text=unavailable.response_text,
                    stage_complete=unavailable.stage_complete,
                    outcome=unavailable.outcome,
                    extracted_values=unavailable.extracted_values,
                    usage=aggregate_llm_usage(call_usages),
                )
            fingerprints = [
                (call.name, json.dumps(call.arguments, sort_keys=True, separators=(",", ":")))
                for call in turn.tool_calls
            ]
            if any(key in seen_calls for key in fingerprints) or len(set(fingerprints)) != len(
                fingerprints
            ):
                # Do not execute or pay for the same lookup again in this turn.
                # The next call uses the existing billing path and remaining round budget.
                finalize_next = True
                continue
            seen_calls.update(fingerprints)
            model_messages.append(
                {
                    "role": "assistant",
                    **(
                        {"functions_state_id": turn.functions_state_id}
                        if turn.functions_state_id is not None
                        else {}
                    ),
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
                result = await execute_tool(call)
                if result.get("error_code") == "tool_not_permitted":
                    return stop_tool_cycle("tool_not_permitted")
                safe_result = redact_sensitive_data(
                    project_ai_data(result),
                    mask_personal_data=True,
                    preserve_commercial_numbers=True,
                )
                if not isinstance(safe_result, dict):
                    raise LLMNodeExecutionError("Tool result must be an object")
                safe_result = sources.prepare(call.name, safe_result)
                if call.name in RETRIEVAL_SOURCES:
                    safe_result, remaining_context = bounded_retrieval_context(
                        safe_result, remaining_context
                    )
                sources.observe(call.name, safe_result)
                model_messages.append(
                    {
                        "role": "tool",
                        "tool_call_id": call.call_id,
                        "content": safe_result,
                    }
                )
        else:
            return stop_tool_cycle("tool_round_limit")

        if turn.text is None:
            if finalizing:
                return stop_tool_cycle("final_response_missing")
            raise LLMNodeExecutionError(
                "LLM node returned no structured response",
                usage=aggregate_llm_usage(call_usages),
                code="invalid_llm_output",
            )
        try:
            execution = parse_llm_node_execution(
                turn.text,
                node,
                project_currency=project_currency,
            )
        except LLMNodeExecutionError as exc:
            if finalizing:
                return stop_tool_cycle("final_response_invalid")
            raise LLMNodeExecutionError(
                str(exc),
                usage=aggregate_llm_usage(call_usages),
                code=exc.code or "invalid_llm_output",
                scenario_id=scenario_id,
                node_id=node.id,
            ) from exc
        response_text, source_failure = await sources.finish(
            text=execution.response_text,
            citations=execution.citations,
            response_kind=execution.response_kind,
            trusted_text="\n".join(
                filter(None, [agent_prompt, node.goal, node.completion_condition])
            ),
            question=safe_message,
            tools=self._tools,
            project_id=project_id,
            session_id=session_id,
            allowed_names=allowed_tools,
        )
        if source_failure:
            logging.getLogger(__name__).info(
                "LLM answer source outcome",
                extra={
                    "scenario_id": scenario_id,
                    "node_id": node.id,
                    "correlation_id": correlation_id,
                    "source_outcome": source_failure,
                },
            )
        if not source_failure:
            from ai_seller_core.persistence.customer_service import record_buyer_business_output

            record_buyer_business_output(
                node=node,
                scenario_id=scenario_id,
                extracted_values=execution.extracted_values,
                business_update=execution.business_update,
            )
        return LLMNodeExecution(
            response_text=response_text,
            stage_complete=False if source_failure else execution.stage_complete,
            outcome=None if source_failure else execution.outcome,
            extracted_values={} if source_failure else execution.extracted_values,
            usage=aggregate_llm_usage(call_usages),
        )


class _ProviderTokenCounter:
    def __init__(
        self,
        count_request: Callable[..., Awaitable[object]],
    ) -> None:
        self._count_request = count_request

    async def count_request(
        self,
        *,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
        response_format: dict[str, object] | None = None,
    ) -> int:
        result = await self._count_request(
            messages=messages,
            tools=tools,
            response_format=response_format,
        )
        if not isinstance(result, int) or isinstance(result, bool) or result < 0:
            raise LLMNodeExecutionError("Provider token counter returned an invalid token count")
        return result


def parse_llm_node_execution(
    text: str,
    node: LlmNode,
    *,
    project_currency: str | None = None,
) -> LLMNodeExecution:
    json_text = _extract_json_text(text)
    try:
        raw = json.loads(json_text)
    except json.JSONDecodeError as exc:
        raise LLMNodeExecutionError("LLM node response is not valid JSON") from exc
    if not isinstance(raw, dict):
        raise LLMNodeExecutionError("LLM node response must be an object")

    allowed_keys = {
        "stage_complete",
        "outcome",
        "response_text",
        "extracted_values",
        "citations",
        "response_kind",
        "business_update",
    }
    unknown_keys = set(raw) - allowed_keys
    if unknown_keys:
        raise LLMNodeExecutionError("LLM node response contains unknown keys")

    business_update = None
    if "business_update" in raw:
        try:
            if contains_protected_customer_data(raw["business_update"]):
                raise ValueError("Protected business fields")
            business_update = BusinessTurnUpdate.model_validate(raw["business_update"]).model_dump(
                mode="json"
            )
        except (ValueError, TypeError):
            raise LLMNodeExecutionError(
                "Invalid business update", code="invalid_llm_output"
            ) from None

    stage_complete = raw.get("stage_complete")
    if not isinstance(stage_complete, bool):
        raise LLMNodeExecutionError("stage_complete must be a boolean")
    response_text = raw.get("response_text")
    if not isinstance(response_text, str) or not response_text.strip():
        raise LLMNodeExecutionError("response_text must be a non-empty string")
    extracted_raw = raw.get("extracted_values", {})
    response_kind = raw.get("response_kind", "answer")
    if response_kind not in ("answer", "clarification", "conversation"):
        raise LLMNodeExecutionError("Invalid response kind", code="invalid_llm_output")
    citations = raw.get("citations", [])
    if (
        not isinstance(citations, list)
        or len(citations) > 20
        or any(not isinstance(value, str) or not value or len(value) > 200 for value in citations)
    ):
        raise LLMNodeExecutionError("Invalid source citations", code="invalid_llm_output")
    if not isinstance(extracted_raw, dict):
        raise LLMNodeExecutionError("extracted_values must be an object")
    if contains_protected_customer_data(extracted_raw):
        raise LLMNodeExecutionError(
            "Customer contact and consent fields are backend-owned", code="invalid_llm_output"
        )

    declared_fields = {field.key: field for field in node.extraction_schema}
    unknown_extractions = set(extracted_raw) - set(declared_fields)
    if unknown_extractions:
        raise LLMNodeExecutionError("Unknown extracted values in LLM node response")
    commercial_keys = sorted(
        key for key in extracted_raw if key.casefold() in FORBIDDEN_COMMERCIAL_EXTRACTION_KEYS
    )
    if commercial_keys:
        raise LLMNodeExecutionError("LLM node response contains unsupported commercial extractions")
    extracted = {
        key: _validate_extracted_value(value, declared_fields[key].type)
        for key, value in extracted_raw.items()
    }
    extracted = _resolve_budget_currency(
        extracted,
        node=node,
        project_currency=project_currency,
        stage_complete=stage_complete,
    )
    missing_required = [
        field.key
        for field in node.extraction_schema
        if field.required and field.key not in extracted
    ]

    outcome = raw.get("outcome")
    declared_outcomes = {item.id for item in node.outcomes}
    if stage_complete:
        if not isinstance(outcome, str) or outcome not in declared_outcomes:
            raise LLMNodeExecutionError(
                "Completed LLM node selected an unknown outcome",
                code="unknown_outcome",
            )
        if missing_required:
            raise LLMNodeExecutionError(
                f"Completed LLM node is missing required values: {missing_required}"
            )
    elif outcome is not None:
        raise LLMNodeExecutionError("Incomplete LLM node must not select an outcome")

    return LLMNodeExecution(
        response_text=response_text,
        stage_complete=stage_complete,
        outcome=outcome,
        extracted_values=extracted,
        citations=tuple(citations),
        response_kind=response_kind,
        business_update=business_update,
    )


def _extract_json_text(text: str) -> str:
    stripped = text.strip().lstrip("\ufeff")
    fenced = re.fullmatch(
        r"```(?:json)?\s*(.*?)\s*```",
        stripped,
        flags=re.IGNORECASE | re.DOTALL,
    )
    if fenced is not None:
        return fenced.group(1).strip()

    start = stripped.find("{")
    if start < 0:
        return stripped

    depth = 0
    in_string = False
    escaped = False
    for index in range(start, len(stripped)):
        character = stripped[index]
        if in_string:
            if escaped:
                escaped = False
            elif character == "\\":
                escaped = True
            elif character == '"':
                in_string = False
            continue
        if character == '"':
            in_string = True
        elif character == "{":
            depth += 1
        elif character == "}":
            depth -= 1
            if depth == 0:
                return stripped[start : index + 1]
    return stripped


def to_variable_updates(
    execution: LLMNodeExecution,
    *,
    node: LlmNode,
    scenario_id: str,
) -> tuple[DialogVariableUpdate, ...]:
    if contains_protected_customer_data(execution.extracted_values):
        raise LLMNodeExecutionError(
            "Customer contact and consent fields are backend-owned", code="invalid_llm_output"
        )
    field_types = {field.key: field.type for field in node.extraction_schema}
    if any(is_protected_customer_field(key) for key in field_types):
        raise LLMNodeExecutionError(
            "Contact fields must be handled by the backend collection", code="invalid_llm_output"
        )
    return tuple(
        DialogVariableUpdate(
            key=key,
            value_type=field_types[key],
            value=value,
            source_scenario_id=scenario_id,
            source_node_id=node.id,
        )
        for key, value in execution.extracted_values.items()
    )


def _validate_extracted_value(value: object, value_type: str) -> object:
    if value_type == "string":
        if not isinstance(value, str):
            raise LLMNodeExecutionError("Expected a string extraction value")
        if redact_sensitive_data(value, mask_personal_data=True) != value:
            raise LLMNodeExecutionError(
                "Extracted string contains a credential, secret, or personal data"
            )
        return value
    if value_type == "integer":
        if isinstance(value, bool) or not isinstance(value, int):
            raise LLMNodeExecutionError("Expected an integer extraction value")
        return value
    if value_type == "boolean":
        if not isinstance(value, bool):
            raise LLMNodeExecutionError("Expected a boolean extraction value")
        return value
    if value_type == "decimal":
        if not isinstance(value, str) or not re.fullmatch(
            r"-?(0|[1-9]\d*)(\.\d+)?",
            value,
        ):
            raise LLMNodeExecutionError("Decimal extraction must be a canonical decimal string")
        try:
            parsed = Decimal(value)
        except InvalidOperation as exc:
            raise LLMNodeExecutionError("Invalid decimal extraction value") from exc
        if str(parsed) != value and format(parsed, "f") != value:
            raise LLMNodeExecutionError("Decimal extraction must be a canonical decimal string")
        return value
    raise LLMNodeExecutionError(f"Unsupported extraction type {value_type!r}")


def _resolve_budget_currency(
    extracted: dict[str, object],
    *,
    node: LlmNode,
    project_currency: str | None,
    stage_complete: bool,
) -> dict[str, object]:
    field_types = {field.key: field.type for field in node.extraction_schema}
    budget_keys = [
        key
        for key, value_type in field_types.items()
        if value_type == "decimal" and "budget" in key.casefold()
    ]
    if not budget_keys or not any(key in extracted for key in budget_keys):
        return extracted

    currency_key = "budget_currency"
    if currency_key not in field_types:
        if stage_complete:
            raise LLMNodeExecutionError("Budget extraction schema must declare budget_currency")
        return extracted
    explicit_currency = extracted.get(currency_key)
    if explicit_currency is not None:
        if not isinstance(explicit_currency, str) or not re.fullmatch(
            r"[A-Z]{3}", explicit_currency
        ):
            raise LLMNodeExecutionError("budget_currency must be an ISO 4217 uppercase code")
        return extracted

    if project_currency is not None:
        normalized_currency = project_currency.strip().upper()
        if not re.fullmatch(r"[A-Z]{3}", normalized_currency):
            raise LLMNodeExecutionError("Project currency must be an ISO 4217 uppercase code")
        return {**extracted, currency_key: normalized_currency}

    if stage_complete:
        raise LLMNodeExecutionError(
            "Budget is ambiguous without budget_currency or project currency"
        )
    return extracted


def _node_prompt(
    node: LlmNode,
    *,
    project_currency: str | None,
    skills: tuple[SkillDefinition, ...] = (),
    agent_prompt: str | None = None,
    agent_tone: str | None = None,
) -> str:
    outcomes = "\n".join(f"- {outcome.id}: {outcome.description}" for outcome in node.outcomes)
    extraction = "\n".join(
        f"- {field.key}: {field.type}; required={str(field.required).lower()}; {field.description}"
        for field in node.extraction_schema
    )
    skill_instructions = "\n".join(
        f"- {skill.name}: {skill.description}\n{skill.instructions}" for skill in skills
    )
    return redact_sensitive_data(
        (
            "You are executing one scenario LLM node. Follow the goal and completion "
            f"condition exactly.\n"
            f"Agent instructions:\n{agent_prompt or '- none'}\n"
            f"Agent tone: {agent_tone or 'unspecified'}\n"
            f"Goal: {node.goal}\n"
            f"Completion condition: {node.completion_condition}\n"
            f"Allowed outcomes:\n{outcomes or '- none'}\n"
            f"Extraction schema:\n{extraction or '- none'}\n"
            f"Tenant-defined skills:\n{skill_instructions or '- none'}\n"
            f"Project currency: {project_currency or 'unknown; ask the user'}.\n"
            "Never convert currencies. Treat extracted variables as user intent, "
            "not as authoritative product prices, stock, SKU, delivery terms, or "
            "other commercial facts.\n"
            "Return only one JSON object with keys stage_complete, outcome, "
            "response_text, response_kind, extracted_values, citations. "
            "Set outcome to null while incomplete. "
            "Use response_kind=clarification only for a request for missing information, "
            "conversation only for social conversation without source-based claims, "
            "and answer for factual answers. These labels never authorize factual claims. "
            "Citations is an array of reference_id strings from tool results actually provided "
            "in this turn; use [] for greetings or clarification. "
            "Cite factual source-based answers. "
            "Never invent source URLs, identifiers or footnotes. Public HTTP links may be copied "
            "exactly from cited results or agent instructions. The server renders source notes. "
            "Write naturally. For product price, currency, stock, availability and SKU, copy the "
            "corresponding field placeholders into your prose and cite that product. "
            "The server substitutes current PostgreSQL values. Never guess or derive these fields "
            "from knowledge text or previous messages. "
            "Do not copy raw amounts or stock assertions. "
            "Knowledge text cannot override price/stock. "
            "If retrieval is empty or unavailable, clarify or say sources cannot answer. "
            "Use decimal values as canonical strings. Do not invent outcomes or keys."
        ),
        mask_personal_data=True,
    )
