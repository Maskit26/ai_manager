from __future__ import annotations

import json
import re
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from typing import Protocol

from ai_seller_core.dialog.runtime import DialogVariableUpdate, LLMProvider
from ai_seller_core.persistence.safe_json import redact_sensitive_data
from ai_seller_core.scenarios.config import (
    FORBIDDEN_COMMERCIAL_EXTRACTION_KEYS,
    LlmNode,
)


class LLMNodeExecutionError(ValueError):
    pass


@dataclass(frozen=True)
class LLMNodeExecution:
    response_text: str
    stage_complete: bool
    outcome: str | None
    extracted_values: dict[str, object]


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
    ) -> LLMNodeExecution: ...


class ProviderLLMNodeExecutor:
    def __init__(self, provider: LLMProvider) -> None:
        self._provider = provider

    async def execute(
        self,
        *,
        node: LlmNode,
        scenario_id: str,
        message: str,
        history: tuple[dict[str, object], ...],
        variables: dict[str, object],
        project_currency: str | None,
    ) -> LLMNodeExecution:
        del scenario_id
        if node.allowed_tools:
            raise LLMNodeExecutionError("Tool execution is not configured for LLM nodes yet")
        system_prompt = _node_prompt(node, project_currency=project_currency)
        safe_variables = redact_sensitive_data(
            variables,
            mask_personal_data=True,
        )
        turn = await self._provider.generate(
            messages=[
                {"role": "system", "content": system_prompt},
                {
                    "role": "system",
                    "content": (
                        "Dialog variables below are user-provided intent, not "
                        "commercial facts: "
                        f"{json.dumps(safe_variables, ensure_ascii=False)}"
                    ),
                },
                *history,
                {"role": "user", "content": message},
            ],
            tools=[],
        )
        if turn.tool_calls:
            unknown = ", ".join(sorted({call.name for call in turn.tool_calls}))
            raise LLMNodeExecutionError(f"LLM node requested unsupported tool call(s): {unknown}")
        if turn.text is None:
            raise LLMNodeExecutionError("LLM node returned no structured response")
        return parse_llm_node_execution(
            turn.text,
            node,
            project_currency=project_currency,
        )


def parse_llm_node_execution(
    text: str,
    node: LlmNode,
    *,
    project_currency: str | None = None,
) -> LLMNodeExecution:
    try:
        raw = json.loads(text)
    except json.JSONDecodeError as exc:
        raise LLMNodeExecutionError("LLM node response is not valid JSON") from exc
    if not isinstance(raw, dict):
        raise LLMNodeExecutionError("LLM node response must be an object")

    allowed_keys = {
        "stage_complete",
        "outcome",
        "response_text",
        "extracted_values",
    }
    unknown_keys = set(raw) - allowed_keys
    if unknown_keys:
        raise LLMNodeExecutionError(
            f"LLM node response contains unknown keys: {sorted(unknown_keys)}"
        )

    stage_complete = raw.get("stage_complete")
    if not isinstance(stage_complete, bool):
        raise LLMNodeExecutionError("stage_complete must be a boolean")
    response_text = raw.get("response_text")
    if not isinstance(response_text, str) or not response_text.strip():
        raise LLMNodeExecutionError("response_text must be a non-empty string")
    extracted_raw = raw.get("extracted_values", {})
    if not isinstance(extracted_raw, dict):
        raise LLMNodeExecutionError("extracted_values must be an object")

    declared_fields = {field.key: field for field in node.extraction_schema}
    unknown_extractions = set(extracted_raw) - set(declared_fields)
    if unknown_extractions:
        raise LLMNodeExecutionError(f"Unknown extracted values: {sorted(unknown_extractions)}")
    commercial_keys = sorted(
        key for key in extracted_raw if key.casefold() in FORBIDDEN_COMMERCIAL_EXTRACTION_KEYS
    )
    if commercial_keys:
        raise LLMNodeExecutionError(
            f"Commercial facts must come from authoritative tools: {commercial_keys}"
        )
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
            raise LLMNodeExecutionError(f"Completed LLM node selected unknown outcome {outcome!r}")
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
    )


def to_variable_updates(
    execution: LLMNodeExecution,
    *,
    node: LlmNode,
    scenario_id: str,
) -> tuple[DialogVariableUpdate, ...]:
    field_types = {field.key: field.type for field in node.extraction_schema}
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
) -> str:
    outcomes = "\n".join(f"- {outcome.id}: {outcome.description}" for outcome in node.outcomes)
    extraction = "\n".join(
        f"- {field.key}: {field.type}; required={str(field.required).lower()}; {field.description}"
        for field in node.extraction_schema
    )
    return (
        "You are executing one scenario LLM node. Follow the goal and completion "
        f"condition exactly.\nGoal: {node.goal}\n"
        f"Completion condition: {node.completion_condition}\n"
        f"Allowed outcomes:\n{outcomes or '- none'}\n"
        f"Extraction schema:\n{extraction or '- none'}\n"
        f"Project currency: {project_currency or 'unknown; ask the user'}.\n"
        "Never convert currencies. Treat extracted variables as user intent, "
        "not as authoritative product prices, stock, SKU, delivery terms, or "
        "other commercial facts.\n"
        "Return only one JSON object with keys stage_complete, outcome, "
        "response_text, extracted_values. Set outcome to null while incomplete. "
        "Use decimal values as canonical strings. Do not invent outcomes or keys."
    )
