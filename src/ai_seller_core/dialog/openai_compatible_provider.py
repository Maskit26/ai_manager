from __future__ import annotations

import asyncio
import hashlib
import json
import re
import time
from collections.abc import Awaitable, Callable, Mapping
from typing import Any, Literal, overload
from uuid import uuid4

import httpx
from pydantic import SecretStr

from ai_seller_core.dialog.embedding_provider import EmbeddingResult, _parse_embedding
from ai_seller_core.dialog.model_contract import InputTokenEstimate, validate_model_settings
from ai_seller_core.dialog.provider_errors import (
    LLMProviderAmbiguousError,
    LLMProviderCallError,
    LLMProviderConfigurationError,
    LLMProviderModelUnavailableError,
    LLMProviderTemporaryError,
)
from ai_seller_core.dialog.runtime import ModelTurn, ToolCall
from ai_seller_core.persistence.safe_json import (
    project_ai_data,
    project_ai_history,
    redact_sensitive_data,
)


class ModelCatalogCache:
    """Bounded, connection-specific catalog shared by runtime provider instances."""

    def __init__(
        self, *, ttl_seconds: float = 60.0, clock: Callable[[], float] = time.monotonic
    ) -> None:
        if ttl_seconds <= 0:
            raise ValueError("Catalog TTL must be positive")
        self._ttl_seconds = ttl_seconds
        self._clock = clock
        self._connection: tuple[str, ...] | None = None
        self._model_ids: frozenset[str] = frozenset()
        self._expires_at = 0.0
        self._lock = asyncio.Lock()

    async def get_model_ids(
        self,
        connection: tuple[str, ...],
        loader: Callable[[], Awaitable[list[dict[str, object]]]],
    ) -> frozenset[str]:
        async with self._lock:
            if self._connection != connection or self._clock() >= self._expires_at:
                models = await loader()
                model_ids = frozenset(str(model["id"]) for model in models)
                self._connection = connection
                self._model_ids = model_ids
                self._expires_at = self._clock() + self._ttl_seconds
            return self._model_ids

    def invalidate(self) -> None:
        self._connection = None
        self._expires_at = 0.0


class OpenAICompatibleProvider:
    supports_structured_output = True

    def _prepare_inputs(
        self, messages: list[dict[str, object]], tools: list[dict[str, object]]
    ) -> tuple[list[dict[str, object]], list[dict[str, object]], dict[str, str]]:
        safe_messages = [
            redact_sensitive_data(
                project_ai_data(message),
                mask_personal_data=True,
                preserve_commercial_numbers=isinstance(message, dict)
                and message.get("role") == "tool",
            )
            for message in project_ai_history(messages)
        ]
        safe_tools = redact_sensitive_data(project_ai_data(tools), mask_personal_data=True)
        if not all(isinstance(message, dict) for message in safe_messages):
            raise TypeError("LLM messages must be a list of objects")
        if not isinstance(safe_tools, list) or not all(
            isinstance(tool, dict) for tool in safe_tools
        ):
            raise TypeError("LLM tools must be a list of objects")
        normalized_messages = [_normalize_message(message) for message in safe_messages]
        normalized_tools = [_normalize_tool(tool) for tool in safe_tools]
        if self._tool_protocol == "tools":
            return normalized_messages, normalized_tools, {}
        names = {}
        functions = []
        for tool in normalized_tools:
            function = dict(tool["function"])
            name = function.get("name")
            if not isinstance(name, str) or not name:
                raise ValueError("LLM tool must have a function name")
            alias = _function_alias(name)
            if alias in names and names[alias] != name:
                raise ValueError("Function aliases must be unique")
            names[alias] = name
            function["name"] = alias
            functions.append(function)
        aliases = {name: alias for alias, name in names.items()}
        return (
            [_function_message(message, aliases) for message in normalized_messages],
            functions,
            names,
        )

    def build_structured_output_response_format(
        self, schema: dict[str, object]
    ) -> dict[str, object]:
        if self._structured_output_format == "json_schema_inline":
            return {"type": "json_schema", "schema": schema, "strict": True}
        if self._structured_output_format == "json_schema":
            return {
                "type": "json_schema",
                "json_schema": {"name": "scenario_result", "schema": schema, "strict": True},
            }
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
        tool_protocol: Literal["tools", "functions"] = "tools",
        structured_output_format: Literal[
            "json_object", "json_schema", "json_schema_inline"
        ] = "json_object",
        token_counter_protocol: Literal["disabled", "tokens_count", "context_budget"] = "disabled",
        catalog_cache: ModelCatalogCache | None = None,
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
        if tool_protocol not in {"tools", "functions"}:
            raise ValueError("Unsupported LLM tool protocol")
        if structured_output_format not in {"json_object", "json_schema", "json_schema_inline"}:
            raise ValueError("Unsupported LLM structured output format")
        if token_counter_protocol not in {"disabled", "tokens_count", "context_budget"}:
            raise ValueError("Unsupported LLM token counter protocol")

        self._client = client
        self._base_url = base_url.rstrip("/")
        self._api_key = api_key
        self._model_id = model_id.strip() if model_id is not None else None
        self._auth_url = auth_url
        self._auth_scope = auth_scope
        self._timeout_seconds = timeout_seconds
        self._model_settings = validate_model_settings(model_settings, capabilities={})
        self._maximum_output_tokens = maximum_output_tokens
        self._tool_protocol = tool_protocol
        self._structured_output_format = structured_output_format
        self._token_counter_protocol = token_counter_protocol
        self._catalog_cache = catalog_cache if catalog_cache is not None else ModelCatalogCache()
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
        if data and not models:
            raise LLMProviderAmbiguousError("LLM model catalog contained no valid model IDs")
        return models

    async def ensure_model_available(self) -> None:
        if self._model_id is None:
            raise LLMProviderConfigurationError("Model ID is not configured")
        connection = (
            self._base_url,
            self._auth_url or "",
            self._auth_scope or "",
            hashlib.sha256(self._api_key.get_secret_value().encode()).hexdigest(),
        )
        try:
            model_ids = await self._catalog_cache.get_model_ids(connection, self.list_models)
        except LLMProviderAmbiguousError as error:
            # Reading metadata cannot submit generation or embeddings. A catalog
            # outage is safe to retry and does not prove that the model is absent.
            raise LLMProviderTemporaryError(
                "provider_catalog_unavailable: Could not verify model availability"
            ) from error
        except LLMProviderTemporaryError:
            raise
        except LLMProviderCallError as error:
            raise LLMProviderConfigurationError(
                "provider_configuration_error: Could not read the model catalog; "
                "check the provider connection and credentials"
            ) from error
        if self._model_id not in model_ids:
            raise LLMProviderModelUnavailableError(self._model_id)

    async def generate(
        self,
        *,
        messages: list[dict[str, object]],
        tools: list[dict[str, object]],
        response_format: dict[str, object] | None = None,
    ) -> ModelTurn:
        if self._model_id is None:
            raise LLMProviderCallError("LLM model ID is not configured")
        request_body: dict[str, object] = {
            "model": self._model_id,
            "stream": False,
        }
        prepared_messages, prepared_tools, function_names = self._prepare_inputs(messages, tools)
        request_body["messages"] = prepared_messages
        request_body.update(self._model_settings)
        if self._maximum_output_tokens is not None:
            request_body["max_tokens"] = self._maximum_output_tokens
        if prepared_tools:
            if self._tool_protocol == "functions":
                request_body["functions"] = prepared_tools
                request_body["function_call"] = "auto"
            else:
                request_body["tools"] = prepared_tools
        elif self._tool_protocol == "functions":
            request_body["function_call"] = "none"
        elif any(message.get("tool_calls") for message in prepared_messages):
            request_body["tool_choice"] = "none"
        if response_format is not None:
            request_body["response_format"] = project_ai_data(response_format)

        response = await self._request(
            "POST",
            f"{self._base_url}/chat/completions",
            json=request_body,
        )
        payload = self._json_payload(response, "completion")
        if self._tool_protocol == "functions":
            payload = _function_completion(payload, function_names)
        return _parse_completion(payload)

    async def embed(self, *, texts: list[str]) -> EmbeddingResult:
        if not texts or any(not isinstance(text, str) for text in texts):
            raise ValueError("Embedding texts must be a non-empty string list")
        if self._model_id is None:
            raise LLMProviderCallError("Embedding model ID is not configured")
        safe_texts = redact_sensitive_data(project_ai_data(texts), mask_personal_data=True)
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
        if self._token_counter_protocol == "disabled":
            raise LLMProviderCallError("Exact token counting is not configured for this connection")
        if self._model_id is None:
            raise LLMProviderCallError("A model_id is required for exact token counting")

        prepared_messages, prepared_tools, _ = self._prepare_inputs(messages, tools)
        inputs = [
            json.dumps(
                message,
                ensure_ascii=False,
                separators=(",", ":"),
            )
            for message in prepared_messages
        ]
        inputs.extend(
            json.dumps(
                tool,
                ensure_ascii=False,
                separators=(",", ":"),
            )
            for tool in prepared_tools
        )
        if response_format is not None:
            inputs.append(
                json.dumps(
                    project_ai_data(response_format),
                    ensure_ascii=False,
                    separators=(",", ":"),
                )
            )
        if not inputs:
            return 0

        if self._token_counter_protocol == "context_budget":
            # This estimate is only for prompt/history limits. The billed path reserves
            # the full context window and settles exclusively from provider usage.
            return InputTokenEstimate(sum(len(item.encode("utf-8")) + 32 for item in inputs))

        response = await self._request(
            "POST",
            f"{self._base_url}/tokens/count",
            json={"model": self._model_id, "input": inputs},
        )
        payload = self._json_payload(response, "token count", allow_list=True)
        token_rows = payload if isinstance(payload, list) else payload.get("tokens")
        if not isinstance(token_rows, list) or len(token_rows) != len(inputs):
            raise LLMProviderAmbiguousError(
                "Token count response does not match the submitted inputs"
            )

        counts: list[int] = []
        for token_row in token_rows:
            if not isinstance(token_row, Mapping):
                raise LLMProviderAmbiguousError("Token count response contains an invalid entry")
            count = token_row.get("tokens")
            if isinstance(count, bool) or not isinstance(count, int) or count < 0:
                raise LLMProviderAmbiguousError(
                    "Token count response contains an invalid token count"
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
            if (
                method == "POST"
                and self._model_id is not None
                and details.get("code")
                in ("model_not_found", "model_not_available", "model_unavailable")
            ):
                self._catalog_cache.invalidate()
                raise LLMProviderModelUnavailableError(self._model_id)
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


def _function_alias(name: str) -> str:
    alias = re.sub(r"[^a-zA-Z0-9_]", "_", name)
    return "tool_" + alias if not alias or alias[0].isdigit() else alias


def _function_message(message: dict[str, object], aliases: dict[str, str]) -> dict[str, object]:
    result = dict(message)
    if result.get("role") == "tool":
        result["role"] = "function"
        result.pop("tool_call_id", None)
    calls = result.pop("tool_calls", None)
    if calls is not None:
        if len(calls) != 1:
            raise ValueError("Functions protocol accepts one call per assistant message")
        function = dict(calls[0]["function"])
        name = function["name"]
        function["name"] = aliases.get(name, _function_alias(name))
        try:
            arguments = json.loads(function["arguments"])
        except json.JSONDecodeError as exc:
            raise LLMProviderCallError(
                "Function-call history contains malformed arguments"
            ) from exc
        if not isinstance(arguments, dict):
            raise LLMProviderCallError("Function-call history arguments must be an object")
        function["arguments"] = arguments
        result["function_call"] = function
    result.setdefault("content", "")
    return result


def _function_completion(payload: object, names: dict[str, str]) -> object:
    # All protocol variants still pass through the same ToolExecutor policy.
    if not isinstance(payload, Mapping):
        return payload
    choices = payload.get("choices")
    if not isinstance(choices, list) or not choices or not isinstance(choices[0], Mapping):
        return payload
    message = choices[0].get("message")
    if not isinstance(message, Mapping):
        return payload
    function = message.get("function_call")
    if function is None:
        return payload
    if not isinstance(function, Mapping):
        raise LLMProviderAmbiguousError("LLM service returned an invalid function call")
    name = function.get("name")
    if not isinstance(name, str) or not name:
        raise LLMProviderAmbiguousError("LLM service returned a function call without a name")
    if message.get("tool_calls"):
        raise LLMProviderAmbiguousError("LLM service returned conflicting function call formats")
    adapted_message = dict(message)
    adapted_message["tool_calls"] = [
        {
            "id": str(uuid4()),
            "function": {"name": names.get(name, name), "arguments": function.get("arguments")},
        }
    ]
    adapted_choice = {**choices[0], "message": adapted_message}
    return {**payload, "choices": [adapted_choice, *choices[1:]]}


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

    for key in ("name", "tool_call_id", "function_call", "functions_state_id"):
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
    if message.get("function_call") is not None and not raw_tool_calls:
        raise LLMProviderAmbiguousError(
            "LLM service returned an unexpected function-call protocol; "
            "verify the connection configuration"
        )
    if not isinstance(raw_tool_calls, list):
        raise LLMProviderAmbiguousError("LLM service returned invalid tool calls")
    tool_calls = tuple(_parse_tool_call(tool_call) for tool_call in raw_tool_calls)

    usage = payload.get("usage")
    if not isinstance(usage, Mapping):
        raise LLMProviderAmbiguousError("LLM service response did not include token usage")
    input_tokens = _token_count(usage.get("prompt_tokens"), "prompt_tokens")
    output_tokens = _token_count(usage.get("completion_tokens"), "completion_tokens")
    state_id = message.get("functions_state_id")
    if state_id is not None and (not isinstance(state_id, str) or not state_id):
        raise LLMProviderAmbiguousError("LLM service returned an invalid function state ID")
    return ModelTurn(
        text=text,
        tool_calls=tool_calls,
        input_tokens=input_tokens,
        output_tokens=output_tokens,
        functions_state_id=state_id,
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
