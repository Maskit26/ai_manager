from __future__ import annotations

from collections.abc import Mapping
from datetime import datetime

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ai_seller_core.dialog.model_contract import (
    ModelSettingsError,
    TokenCounterRegistry,
    ValidatedModel,
    validate_model_settings,
)
from ai_seller_core.dialog.provider_errors import LLMProviderAmbiguousError
from ai_seller_core.dialog.runtime import LLMProvider, ModelTurn
from ai_seller_core.persistence.billing_models import LlmModel
from ai_seller_core.persistence.llm_handoff_service import (
    LLMHandoffResult,
    LLMProviderResult,
    run_llm_handoff,
)
from ai_seller_core.persistence.usage_service import (
    PricingConfigurationError,
    calculate_llm_cost,
)


class ProviderConfigurationError(ValueError):
    pass


async def prepare_llm_call(
    session_factory: async_sessionmaker[AsyncSession],
    token_counters: TokenCounterRegistry,
    *,
    model_id: str,
    price_version: int,
    model_settings: Mapping[str, object] | None,
    messages: list[dict[str, object]],
    tools: list[dict[str, object]],
    maximum_output_tokens: int,
) -> ValidatedModel:
    if maximum_output_tokens < 1:
        raise ProviderConfigurationError("maximum_output_tokens must be positive")

    counter = token_counters.get(model_id)
    async with session_factory() as db:
        model = await db.scalar(
            select(LlmModel).where(
                LlmModel.model_id == model_id,
                LlmModel.version == price_version,
            )
        )
    if model is None:
        raise PricingConfigurationError(
            f"Price version {model_id!r} v{price_version} does not exist"
        )
    if not model.is_active:
        raise PricingConfigurationError(
            f"Price version {model_id!r} v{price_version} is not active"
        )
    if model.input_price_per_1k is None or model.output_price_per_1k is None:
        raise PricingConfigurationError(
            f"Price version {model_id!r} v{price_version} has incomplete base pricing"
        )

    try:
        validated_settings = validate_model_settings(
            model_settings,
            capabilities=model.capabilities,
        )
    except ModelSettingsError:
        raise

    if tools and model.capabilities.get("tools") is not True:
        raise ModelSettingsError("The selected model does not support tools")
    input_tokens = counter.count_request(messages=messages, tools=tools)
    if isinstance(input_tokens, bool) or not isinstance(input_tokens, int) or input_tokens < 0:
        raise ProviderConfigurationError(
            "Exact token counter returned an invalid input token count"
        )

    context_window = model.capabilities.get("context_window_tokens")
    if context_window is not None:
        if (
            isinstance(context_window, bool)
            or not isinstance(context_window, int)
            or context_window < 1
        ):
            raise ProviderConfigurationError(
                "Model context_window_tokens capability must be a positive integer"
            )
        if input_tokens + maximum_output_tokens > context_window:
            raise ProviderConfigurationError(
                "Prompt and maximum output exceed the selected model context window"
            )

    maximum_cost = calculate_llm_cost(
        model,
        input_tokens=input_tokens,
        output_tokens=maximum_output_tokens,
    )
    return ValidatedModel(
        model_id=model.model_id,
        price_version=model.version,
        settings=validated_settings,
        maximum_output_tokens=maximum_output_tokens,
        input_price_per_1k=model.input_price_per_1k,
        output_price_per_1k=model.output_price_per_1k,
        input_tokens=input_tokens,
        maximum_cost=maximum_cost,
    )


async def run_billed_llm_call(
    session_factory: async_sessionmaker[AsyncSession],
    token_counters: TokenCounterRegistry,
    *,
    provider: LLMProvider,
    account_id: str,
    project_id: str,
    operation_id: str,
    model_id: str,
    price_version: int,
    model_settings: Mapping[str, object] | None,
    maximum_output_tokens: int,
    messages: list[dict[str, object]],
    tools: list[dict[str, object]],
    period_start: datetime,
    period_end: datetime | None = None,
) -> LLMHandoffResult[ModelTurn]:
    if getattr(provider, "model_id", None) != model_id:
        raise ProviderConfigurationError("Provider model_id must equal the billed model_id")
    configured_output_limit = getattr(provider, "maximum_output_tokens", None)
    if configured_output_limit != maximum_output_tokens:
        raise ProviderConfigurationError(
            "Provider request max_tokens must equal the billed maximum output limit"
        )
    prepared = await prepare_llm_call(
        session_factory,
        token_counters,
        model_id=model_id,
        price_version=price_version,
        model_settings=model_settings,
        messages=messages,
        tools=tools,
        maximum_output_tokens=maximum_output_tokens,
    )
    if getattr(provider, "model_settings", None) != prepared.settings:
        raise ProviderConfigurationError(
            "Provider model settings must equal the validated release settings"
        )

    async def call_provider() -> LLMProviderResult[ModelTurn]:
        turn = await provider.generate(messages=messages, tools=tools)
        if turn.input_tokens is None or turn.output_tokens is None:
            raise LLMProviderAmbiguousError(
                "Provider response did not contain required token usage"
            )
        if turn.input_tokens != prepared.input_tokens:
            raise LLMProviderAmbiguousError(
                "Provider input usage does not match the exact pre-call token count"
            )
        if turn.output_tokens > maximum_output_tokens:
            raise LLMProviderAmbiguousError(
                "Provider output usage exceeds the reserved output limit"
            )
        return LLMProviderResult(
            response=turn,
            input_tokens=turn.input_tokens,
            output_tokens=turn.output_tokens,
        )

    return await run_llm_handoff(
        session_factory,
        provider_call=call_provider,
        account_id=account_id,
        project_id=project_id,
        operation_id=operation_id,
        maximum_cost=prepared.maximum_cost,
        model_id=prepared.model_id,
        price_version=prepared.price_version,
        period_start=period_start,
        period_end=period_end,
    )
