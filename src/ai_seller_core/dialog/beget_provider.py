from __future__ import annotations

import json
from collections.abc import Mapping
from typing import Any

import httpx
from pydantic import SecretStr

from ai_seller_core.core.config import Settings
from ai_seller_core.dialog.model_contract import validate_model_settings
from ai_seller_core.dialog.provider_errors import (
    LLMProviderAmbiguousError,
    LLMProviderCallError,
    LLMProviderTemporaryError,
)
from ai_seller_core.dialog.runtime import ModelTurn, ToolCall
from ai_seller_core.persistence.safe_json import redact_sensitive_data


class BegetProviderConfigurationError(ValueError):
    pass


class BegetOpenAIProvider:
    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        base_url: str,
        api_key: SecretStr,
        model_id: str,
        timeout_seconds: float = 30.0,
        model_settings: Mapping[str, object] | None = None,
        maximum_output_tokens: int | None = None,
    ) -> None:
        if not base_url.startswith("https://"):
            raise BegetProviderConfigurationError("Beget base URL must use HTTPS")
        if not model_id.strip():
            raise BegetProviderConfigurationError("Beget model ID must not be empty")
        if timeout_seconds <= 0:
            raise BegetProviderConfigurationError("Beget timeout must be positive")
        if maximum_output_tokens is not None and maximum_output_tokens < 1:
            raise BegetProviderConfigurationError("Beget maximum output tokens must be positive")

        self._client = client
        self._endpoint = f"{base_url.rstrip('/')}/chat/completions"
        self._api_key = api_key
        self._model_id = model_id.strip()
        self._timeout_seconds = timeout_seconds
        self._model_settings = validate_model_settings(
            model_settings,
            capabilities={"temperature": True},
        )
        self._maximum_output_tokens = maximum_output_tokens

    @property
    def maximum_output_tokens(self) -> int | None:
        return self._maximum_output_tokens

    @property
    def model_id(self) -> str:
        return self._model_id

    @property
    def model_settings(self) -> dict[str, object]:
        return dict(self._model_settings)

    @classmethod
    def from_settings(
        cls,
        *,
        client: httpx.AsyncClient,
        settings: Settings,
        model_settings: Mapping[str, object] | None = None,
        maximum_output_tokens: int | None = None,
    ) -> BegetOpenAIProvider:
        if settings.beget_api_key is None:
            raise BegetProviderConfigurationError("BEGET_API_KEY is not configured")
        if settings.beget_model_id is None:
            raise BegetProviderConfigurationError("BEGET_MODEL_ID is not configured")
        return cls(
            client=client,
            base_url=str(settings.beget_base_url),
            api_key=settings.beget_api_key,
            model_id=settings.beget_model_id,
            timeout_seconds=settings.beget_timeout_seconds,
            model_settings=model_settings,
            maximum_output_tokens=maximum_output_tokens,
        )

    async def generate(
        self,
        *,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
        response_format: dict[str, object] | None = None,
    ) -> ModelTurn:
        safe_messages = redact_sensitive_data(messages, mask_personal_data=True)
        safe_tools = redact_sensitive_data(tools, mask_personal_data=True)
        if not isinstance(safe_messages, list) or not all(
            isinstance(message, dict) for message in safe_messages
        ):
            raise TypeError("LLM messages must be a list of objects")
        if not isinstance(safe_tools, list) or not all(
            isinstance(tool, dict) for tool in safe_tools
        ):
            raise TypeError("LLM tools must be a list of objects")
        request_body: dict[str, object] = {
            "model": self._model_id,
            "messages": [_normalize_message(message) for message in safe_messages],
            "stream": False,
        }
        request_body.update(self._model_settings)
        if self._maximum_output_tokens is not None:
            request_body["max_tokens"] = self._maximum_output_tokens
        if tools:
            request_body["tools"] = [_normalize_tool(tool) for tool in safe_tools]
        if response_format is not None:
            request_body["response_format"] = response_format

        try:
            response = await self._client.post(
                self._endpoint,
                headers={
                    "Authorization": f"Bearer {self._api_key.get_secret_value()}",
                    "Accept": "application/json",
                    "Content-Type": "application/json",
                },
                json=request_body,
                timeout=self._timeout_seconds,
            )
        except httpx.TransportError as exc:
            raise LLMProviderAmbiguousError(
                "Beget request outcome is unknown after a transport failure"
            ) from exc

        if response.status_code == 202 or response.status_code == 408:
            raise LLMProviderAmbiguousError(
                f"Beget returned HTTP {response.status_code}; request outcome is unknown"
            )
        if response.status_code == 429:
            raise LLMProviderTemporaryError("Beget rate-limited the request with HTTP 429")
        if 400 <= response.status_code < 500:
            raise LLMProviderCallError(
                f"Beget rejected the request with HTTP {response.status_code}"
            )
        if not 200 <= response.status_code < 300:
            raise LLMProviderAmbiguousError(
                f"Beget returned HTTP {response.status_code}; request outcome is unknown"
            )

        try:
            payload = response.json()
        except ValueError as exc:
            raise LLMProviderAmbiguousError(
                "Beget returned an unreadable response; request outcome is unknown"
            ) from exc
        return _parse_completion(payload)


def _normalize_message(message: dict[str, object]) -> dict[str, object]:
    role = message.get("role")
    if not isinstance(role, str):
        raise ValueError("LLM message role must be a string")

    normalized: dict[str, object] = {"role": role}
    if "content" in message:
        content = message["content"]
        if isinstance(content, str) or content is None or isinstance(content, list):
            normalized["content"] = content
        else:
            normalized["content"] = _json_text(content)

    for key in ("name", "tool_call_id", "function_call"):
        if key in message:
            normalized[key] = message[key]

    if "tool_calls" in message:
        raw_tool_calls = message["tool_calls"]
        if not isinstance(raw_tool_calls, list):
            raise ValueError("LLM message tool_calls must be a list")
        normalized["tool_calls"] = [
            _normalize_message_tool_call(tool_call) for tool_call in raw_tool_calls
        ]
    return normalized


def _normalize_message_tool_call(value: object) -> dict[str, object]:
    if not isinstance(value, Mapping):
        raise ValueError("LLM message tool call must be an object")

    tool_call_id = value.get("id")
    if not isinstance(tool_call_id, str) or not tool_call_id:
        raise ValueError("LLM message tool call must have an ID")

    function = value.get("function")
    if isinstance(function, Mapping):
        name = function.get("name")
        arguments = function.get("arguments", "{}")
    else:
        name = value.get("name")
        arguments = value.get("arguments", {})
    if not isinstance(name, str) or not name:
        raise ValueError("LLM message tool call must have a function name")
    if isinstance(arguments, str):
        arguments_text = arguments
    else:
        arguments_text = _json_text(arguments)

    return {
        "id": tool_call_id,
        "type": "function",
        "function": {"name": name, "arguments": arguments_text},
    }


def _normalize_tool(tool: dict[str, object]) -> dict[str, object]:
    function = tool.get("function")
    if isinstance(function, Mapping):
        return {"type": "function", "function": dict(function)}

    name = tool.get("name")
    if not isinstance(name, str) or not name:
        raise ValueError("LLM tool must have a function name")
    normalized_function: dict[str, object] = {"name": name}
    for key in ("description", "parameters"):
        if key in tool:
            normalized_function[key] = tool[key]
    return {"type": "function", "function": normalized_function}


def _parse_completion(payload: Any) -> ModelTurn:
    if not isinstance(payload, Mapping):
        raise LLMProviderAmbiguousError("Beget returned an invalid completion response")

    choices = payload.get("choices")
    if not isinstance(choices, list) or not choices:
        raise LLMProviderAmbiguousError("Beget response did not contain a completion choice")
    choice = choices[0]
    if not isinstance(choice, Mapping):
        raise LLMProviderAmbiguousError("Beget returned an invalid completion choice")
    message = choice.get("message")
    if not isinstance(message, Mapping):
        raise LLMProviderAmbiguousError("Beget returned an invalid completion message")

    text = message.get("content")
    if text is not None and not isinstance(text, str):
        raise LLMProviderAmbiguousError("Beget returned non-text completion content")

    raw_tool_calls = message.get("tool_calls", [])
    if not isinstance(raw_tool_calls, list):
        raise LLMProviderAmbiguousError("Beget returned invalid tool calls")
    tool_calls = tuple(_parse_tool_call(tool_call) for tool_call in raw_tool_calls)

    usage = payload.get("usage")
    if not isinstance(usage, Mapping):
        raise LLMProviderAmbiguousError("Beget response did not include token usage")
    input_tokens = _token_count(usage.get("prompt_tokens"), "prompt_tokens")
    output_tokens = _token_count(usage.get("completion_tokens"), "completion_tokens")
    return ModelTurn(
        text=text,
        tool_calls=tool_calls,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
    )


def _parse_tool_call(value: object) -> ToolCall:
    if not isinstance(value, Mapping):
        raise LLMProviderAmbiguousError("Beget returned an invalid tool call")
    call_id = value.get("id")
    function = value.get("function")
    if not isinstance(call_id, str) or not call_id or not isinstance(function, Mapping):
        raise LLMProviderAmbiguousError("Beget returned an incomplete tool call")
    name = function.get("name")
    raw_arguments = function.get("arguments")
    if not isinstance(name, str) or not name:
        raise LLMProviderAmbiguousError("Beget returned a tool call without a function name")

    if isinstance(raw_arguments, str):
        try:
            arguments = json.loads(raw_arguments)
        except json.JSONDecodeError as exc:
            raise LLMProviderAmbiguousError("Beget returned malformed tool arguments") from exc
    else:
        arguments = raw_arguments
    if not isinstance(arguments, dict):
        raise LLMProviderAmbiguousError("Beget tool arguments must be a JSON object")
    return ToolCall(name=name, arguments=arguments, call_id=call_id)


def _token_count(value: object, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise LLMProviderAmbiguousError(f"Beget response contained invalid {field_name} usage")
    return value


def _json_text(value: object) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    except (TypeError, ValueError) as exc:
        raise ValueError("LLM message content must be JSON serializable") from exc
