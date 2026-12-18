from __future__ import annotations

import asyncio
import json
import time
from collections.abc import Mapping
from typing import Any, Literal, overload
from urllib.parse import urlsplit
from uuid import uuid4

import httpx
from pydantic import SecretStr

from ai_seller_core.dialog.embedding_provider import EmbeddingResult, _parse_embedding
from ai_seller_core.dialog.provider_errors import (
    LLMProviderAmbiguousError,
    LLMProviderCallError,
    LLMProviderTemporaryError,
)
from ai_seller_core.dialog.runtime import ModelTurn, ToolCall
from ai_seller_core.persistence.safe_json import redact_sensitive_data


class OpenAICompatibleProvider:
    supports_structured_output = True

    def build_structured_output_response_format(
        self, schema: dict[str, object]
    ) -> dict[str, object]:
        host = (urlsplit(self._base_url).hostname or "").lower()
        if host == "giga.chat" or host.endswith(".giga.chat") or "gigachat" in host:
            return {"type": "json_schema", "schema": schema, "strict": True}
        return {"type": "json_object"}

    def __init__(
        self,
        *,
        client: httpx.AsyncClient,
        base_url: str,
        api_key: SecretStr,
        model_id: str | None = None,
        auth_url: str | None = None,
        auth_scope: str | None = None,
        timeout_seconds: float = 30.0,
        model_settings: Mapping[str, object] | None = None,
        maximum_output_tokens: int | None = None,
    ) -> None:
        if not base_url.startswith("https://"):
            raise ValueError("LLM base URL must use HTTPS")
        if not api_key.get_secret_value().strip():
            raise ValueError("LLM API key must not be empty")
        if model_id is not None and not model_id.strip():
            raise ValueError("LLM model ID must not be empty")
        if timeout_seconds <= 0:
            raise ValueError("LLM timeout must be positive")
        if maximum_output_tokens is not None and maximum_output_tokens < 1:
            raise ValueError("LLM maximum output tokens must be positive")
        if auth_url is not None and not auth_scope:
            raise ValueError("LLM auth scope is required when an auth URL is configured")

        self._client = client
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._model_id = model_id.strip() if model_id is not None else None
        self._auth_url = auth_url
        self._auth_scope = auth_scope
        self._timeout_seconds = timeout_seconds
        self._model_settings = dict(model_settings or {})
        self._maximum_output_tokens = maximum_output_tokens
        self._oauth_token: str | None = None
        self._oauth_expires_at = 0.0
        self._oauth_lock = asyncio.Lock()

    @property
    def model_id(self) -> str | None:
        return self._model_id

    @property
    def model_settings(self) -> dict[str, object]:
        return dict(self._model_settings)

    @property
    def maximum_output_tokens(self) -> int | None:
        return self._maximum_output_tokens

    async def list_models(self) -> list[dict[str, object]]:
        response = await self._request("GET", f"{self._base_url}/models")
        payload = self._json_payload(response, "model list")
        data = payload.get("data")
        if not isinstance(data, list):
            raise LLMProviderAmbiguousError("LLM model list did not contain a data array")

        models: list[dict[str, object]] = []
        seen: set[str] = set()
        for item in data:
            if not isinstance(item, Mapping):
                continue
            model_id = item.get("id")
            if not isinstance(model_id, str) or not model_id.strip():
                continue
            model_id = model_id.strip()
            if model_id in seen:
                continue
            seen.add(model_id)
            name = item.get("name")
            models.append(
                {
                    "id": model_id,
                    "name": name.strip() if isinstance(name, str) and name.strip() else model_id,
                    "provider_metadata": {
                        key: value for key, value in item.items() if isinstance(key, str)
                    },
                }
            )
        return models

    async def generate(
        self,
        *,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
        response_format: dict[str, object] | None = None,
    ) -> ModelTurn:
        if self._model_id is None:
            raise LLMProviderCallError("LLM model ID is not configured")
        safe_messages = [
            redact_sensitive_data(
                message,
                mask_personal_data=True,
                preserve_commercial_numbers=isinstance(message, dict)
                and message.get("role") == "tool",
            )
            for message in messages
        ]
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
        if safe_tools:
            request_body["tools"] = [_normalize_tool(tool) for tool in safe_tools]
        if response_format is not None:
            request_body["response_format"] = response_format

        response = await self._request(
            "POST",
            f"{self._base_url}/chat/completions",
            json=request_body,
        )
        payload = self._json_payload(response, "completion")
        return _parse_completion(payload)

    async def embed(self, *, texts: list[str]) -> EmbeddingResult:
        if not texts or any(not isinstance(text, str) for text in texts):
            raise ValueError("Embedding texts must be a non-empty string list")
        if self._model_id is None:
            raise LLMProviderCallError("Embedding model ID is not configured")
        safe_texts = redact_sensitive_data(texts, mask_personal_data=True)
        if not isinstance(safe_texts, list) or not all(
            isinstance(text, str) for text in safe_texts
        ):
            raise TypeError("Embedding texts must remain a string list after redaction")

        response = await self._request(
            "POST",
            f"{self._base_url}/embeddings",
            json={"model": self._model_id, "input": safe_texts},
        )
        payload = self._json_payload(response, "embedding")
        return _parse_embedding(payload, expected_count=len(texts))

    async def count_request(
        self,
        *,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
        response_format: dict[str, object] | None = None,
    ) -> int:
        host = urlsplit(self._base_url).hostname or ""
        if not (host == "giga.chat" or host.endswith(".giga.chat") or "gigachat" in host):
            raise LLMProviderCallError(
                "Exact token counting is only available for GigaChat providers"
            )
        if self._model_id is None:
            raise LLMProviderCallError("A model_id is required for GigaChat token counting")

        inputs = [
            json.dumps(
                _normalize_message(message),
                ensure_ascii=False,
                separators=(",", ":"),
            )
            for message in messages
        ]
        inputs.extend(
            json.dumps(
                _normalize_tool(tool),
                ensure_ascii=False,
                separators=(",", ":"),
            )
            for tool in tools
        )
        if response_format is not None:
            inputs.append(
                json.dumps(
                    response_format,
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
            )
        if not inputs:
            return 0

        response = await self._request(
            "POST",
            f"{self._base_url}/tokens/count",
            json={"model": self._model_id, "input": inputs},
        )
        payload = self._json_payload(response, "token count", allow_list=True)
        token_rows = payload if isinstance(payload, list) else payload.get("tokens")
        if not isinstance(token_rows, list) or len(token_rows) != len(inputs):
            raise LLMProviderAmbiguousError(
                "GigaChat token count response does not match the submitted inputs"
            )

        counts: list[int] = []
        for token_row in token_rows:
            if not isinstance(token_row, Mapping):
                raise LLMProviderAmbiguousError(
                    "GigaChat token count response contains an invalid entry"
                )
            count = token_row.get("tokens")
            if isinstance(count, bool) or not isinstance(count, int) or count < 0:
                raise LLMProviderAmbiguousError(
                    "GigaChat token count response contains an invalid token count"
                )
            counts.append(count)
        return sum(counts)

    async def _request(
        self,
        method: str,
        url: str,
        *,
        json: dict[str, object] | None = None,
    ) -> httpx.Response:
        try:
            response = await self._client.request(
                method,
                url,
                headers={
                    **await self._authorization_headers(),
                    "Accept": "application/json",
                    "Content-Type": "application/json",
                },
                json=json,
                timeout=self._timeout_seconds,
            )
        except httpx.TransportError as exc:
            raise LLMProviderAmbiguousError(
                "LLM request outcome is unknown after a transport failure"
            ) from exc

        if response.status_code in {202, 408}:
            raise LLMProviderAmbiguousError(
                f"LLM service returned HTTP {response.status_code}; request outcome is unknown"
            )
        if response.status_code == 429:
            raise LLMProviderTemporaryError("LLM service rate-limited the request with HTTP 429")
        if 400 <= response.status_code < 500:
            details: dict[str, object] = {}
            try:
                error_payload = response.json()
            except ValueError:
                error_payload = None
            if isinstance(error_payload, Mapping):
                error = error_payload.get("error", error_payload)
                if isinstance(error, Mapping):
                    for field in ("code", "type", "param", "message"):
                        value = error.get(field)
                        if isinstance(value, (str, int, float, bool)):
                            safe_value = redact_sensitive_data(
                                value,
                                mask_personal_data=True,
                            )
                            if safe_value is not None:
                                details[field] = safe_value
            request_id = response.headers.get("x-request-id") or response.headers.get("request-id")
            if request_id:
                details["request_id"] = request_id
            detail_text = (
                "; provider_details="
                + ", ".join(f"{key}={value!r}" for key, value in details.items())
                if details
                else ""
            )
            raise LLMProviderCallError(
                f"LLM service rejected the request with HTTP {response.status_code}{detail_text}"
            )
        if not 200 <= response.status_code < 300:
            raise LLMProviderAmbiguousError(
                f"LLM service returned HTTP {response.status_code}; request outcome is unknown"
            )
        return response

    async def _authorization_headers(self) -> dict[str, str]:
        if self._auth_url is None:
            return {"Authorization": f"Bearer {self._api_key.get_secret_value()}"}

        token = await self._oauth_access_token()
        return {"Authorization": f"Bearer {token}"}

    async def _oauth_access_token(self) -> str:
        now = time.time()
        if self._oauth_token is not None and now < self._oauth_expires_at - 30:
            return self._oauth_token

        async with self._oauth_lock:
            now = time.time()
            if self._oauth_token is not None and now < self._oauth_expires_at - 30:
                return self._oauth_token
            assert self._auth_url is not None
            assert self._auth_scope is not None
            credential = self._api_key.get_secret_value()
            authorization = credential if credential.startswith("Basic ") else f"Basic {credential}"
            try:
                response = await self._client.post(
                    self._auth_url,
                    data={"scope": self._auth_scope},
                    headers={
                        "Authorization": authorization,
                        "Accept": "application/json",
                        "Content-Type": "application/x-www-form-urlencoded",
                        "RqUID": str(uuid4()),
                    },
                    timeout=self._timeout_seconds,
                )
            except httpx.TransportError as exc:
                raise LLMProviderAmbiguousError(
                    "LLM authentication outcome is unknown after a transport failure"
                ) from exc
            if not 200 <= response.status_code < 300:
                raise LLMProviderCallError(
                    f"LLM authentication endpoint returned HTTP {response.status_code}"
                )
            payload = self._json_payload(response, "authentication")
            token = payload.get("access_token")
            expires_at = payload.get("expires_at")
            if not isinstance(token, str) or not token:
                raise LLMProviderAmbiguousError(
                    "LLM authentication response did not contain an access token"
                )
            if isinstance(expires_at, bool) or not isinstance(expires_at, (int, float)):
                raise LLMProviderAmbiguousError(
                    "LLM authentication response did not contain a valid expiry"
                )
            self._oauth_token = token
            self._oauth_expires_at = float(expires_at)
            return token

    @overload
    @staticmethod
    def _json_payload(
        response: httpx.Response,
        operation: str,
        *,
        allow_list: Literal[False] = False,
    ) -> Mapping[str, Any]: ...

    @overload
    @staticmethod
    def _json_payload(
        response: httpx.Response,
        operation: str,
        *,
        allow_list: Literal[True],
    ) -> Mapping[str, Any] | list[Any]: ...

    @staticmethod
    def _json_payload(
        response: httpx.Response,
        operation: str,
        *,
        allow_list: bool = False,
    ) -> Mapping[str, Any] | list[Any]:
        try:
            payload = response.json()
        except ValueError as exc:
            raise LLMProviderAmbiguousError(
                f"LLM service returned unreadable {operation} data"
            ) from exc
        if allow_list and isinstance(payload, list):
            return payload
        if not isinstance(payload, Mapping):
            raise LLMProviderAmbiguousError(
                f"LLM service returned invalid {operation} data "
                f"(top-level JSON type: {type(payload).__name__})"
            )
        return payload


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
        raise LLMProviderAmbiguousError("LLM service returned an invalid completion response")

    choices = payload.get("choices")
    if not isinstance(choices, list) or not choices:
        raise LLMProviderAmbiguousError("LLM service response did not contain a completion choice")
    choice = choices[0]
    if not isinstance(choice, Mapping):
        raise LLMProviderAmbiguousError("LLM service returned an invalid completion choice")
    message = choice.get("message")
    if not isinstance(message, Mapping):
        raise LLMProviderAmbiguousError("LLM service returned an invalid completion message")

    text = message.get("content")
    if text is not None and not isinstance(text, str):
        raise LLMProviderAmbiguousError("LLM service returned non-text completion content")

    raw_tool_calls = message.get("tool_calls", [])
    if not isinstance(raw_tool_calls, list):
        raise LLMProviderAmbiguousError("LLM service returned invalid tool calls")
    tool_calls = tuple(_parse_tool_call(tool_call) for tool_call in raw_tool_calls)

    usage = payload.get("usage")
    if not isinstance(usage, Mapping):
        raise LLMProviderAmbiguousError("LLM service response did not include token usage")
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
        raise LLMProviderAmbiguousError("LLM service returned an invalid tool call")
    call_id = value.get("id")
    function = value.get("function")
    if not isinstance(call_id, str) or not call_id or not isinstance(function, Mapping):
        raise LLMProviderAmbiguousError("LLM service returned an incomplete tool call")
    name = function.get("name")
    raw_arguments = function.get("arguments")
    if not isinstance(name, str) or not name:
        raise LLMProviderAmbiguousError("LLM service returned a tool call without a function name")

    if isinstance(raw_arguments, str):
        try:
            arguments = json.loads(raw_arguments)
        except json.JSONDecodeError as exc:
            raise LLMProviderAmbiguousError(
                "LLM service returned malformed tool arguments"
            ) from exc
    else:
        arguments = raw_arguments
    if not isinstance(arguments, dict):
        raise LLMProviderAmbiguousError("LLM tool arguments must be a JSON object")
    return ToolCall(name=name, arguments=arguments, call_id=call_id)


def _token_count(value: object, field_name: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int) or value < 0:
        raise LLMProviderAmbiguousError(
            f"LLM service response contained invalid {field_name} usage"
        )
    return value


def _json_text(value: object) -> str:
    try:
        return json.dumps(value, ensure_ascii=False, separators=(",", ":"))
    except (TypeError, ValueError) as exc:
        raise ValueError("LLM message content must be JSON serializable") from exc
