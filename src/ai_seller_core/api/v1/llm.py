from __future__ import annotations

from decimal import Decimal

import httpx
from fastapi import APIRouter, HTTPException, status
from sqlalchemy import select

from ai_seller_core.api.dependencies import BillingReader, DatabaseSession, PlatformAdmin
from ai_seller_core.api.v1.schemas import (
    COMMON_ERROR_RESPONSES,
    LlmModelRead,
    LlmModelsResponse,
    LlmModelsSyncResponse,
    ProviderModelRead,
    ProviderModelsResponse,
)
from ai_seller_core.core.config import get_settings
from ai_seller_core.dialog.openai_compatible_provider import OpenAICompatibleProvider
from ai_seller_core.dialog.provider_errors import (
    LLMProviderAmbiguousError,
    LLMProviderCallError,
)
from ai_seller_core.persistence.billing_models import LlmModel

router = APIRouter(
    prefix="/llm",
    tags=["LLM"],
    responses=COMMON_ERROR_RESPONSES,
)


async def _list_configured_provider_models() -> list[dict[str, str]]:
    settings = get_settings()
    if settings.llm_base_url is None or settings.llm_api_key is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="LLM REST service is not configured",
        )

    async with httpx.AsyncClient(timeout=settings.llm_timeout_seconds) as client:
        provider = OpenAICompatibleProvider(
            client=client,
            base_url=str(settings.llm_base_url),
            api_key=settings.llm_api_key,
            auth_url=str(settings.llm_auth_url) if settings.llm_auth_url is not None else None,
            auth_scope=settings.llm_auth_scope,
            timeout_seconds=settings.llm_timeout_seconds,
        )
        try:
            return await provider.list_models()
        except (LLMProviderCallError, LLMProviderAmbiguousError) as exc:
            raise HTTPException(
                status_code=status.HTTP_502_BAD_GATEWAY,
                detail="Configured LLM service failed to return its model list",
            ) from exc


def _is_embedding_model(model_id: str) -> bool:
    return "embed" in model_id.casefold()


@router.get(
    "/models",
    response_model=LlmModelsResponse,
    summary="Список доступных LLM-моделей",
    description=(
        "Возвращает только активные модели из каталога платформы, включая цены "
        "и capabilities. Tenant-редактор использует этот каталог для выбора модели."
    ),
)
async def list_llm_models(
    session: DatabaseSession,
    _principal: BillingReader,
) -> LlmModelsResponse:
    async with session.begin():
        models = (
            await session.scalars(
                select(LlmModel)
                .where(LlmModel.is_active.is_(True))
                .order_by(LlmModel.model_id, LlmModel.version)
            )
        ).all()
    return LlmModelsResponse(
        items=[
            LlmModelRead(
                model_id=model.model_id,
                version=model.version,
                name=model.name,
                input_price_per_1k=model.input_price_per_1k,
                output_price_per_1k=model.output_price_per_1k,
                long_context_threshold_tokens=model.long_context_threshold_tokens,
                long_context_input_price_per_1k=model.long_context_input_price_per_1k,
                long_context_output_price_per_1k=model.long_context_output_price_per_1k,
                capabilities=model.capabilities,
            )
            for model in models
        ]
    )


@router.get(
    "/provider-models",
    response_model=ProviderModelsResponse,
    summary="Обнаружение моделей настроенного LLM-провайдера",
    description=(
        "Возвращает сырой список моделей настроенного LLM REST-сервиса только для "
        "platform admin. Наличие модели в этом списке не делает её доступной tenant-ам."
    ),
)
async def list_provider_models(
    _principal: PlatformAdmin,
) -> ProviderModelsResponse:
    models = await _list_configured_provider_models()

    return ProviderModelsResponse(
        items=[ProviderModelRead(model_id=model["id"], name=model["name"]) for model in models]
    )


@router.post(
    "/models/sync",
    response_model=LlmModelsSyncResponse,
    summary="Синхронизация моделей провайдера в каталоге платформы",
    description=(
        "Только platform admin. Активирует все обнаруженные модели для пользователей. "
        "Новые модели создаются с нулевыми внутренними ценами; существующие цены сохраняются. "
        "Баланс пользователей не изменяется."
    ),
)
async def sync_provider_models(
    session: DatabaseSession,
    _principal: PlatformAdmin,
) -> LlmModelsSyncResponse:
    provider_models = await _list_configured_provider_models()
    models_by_id = {model["id"]: model for model in provider_models}
    model_ids = list(models_by_id)
    created_count = 0
    activated_count = 0

    async with session.begin():
        existing_models = (
            await session.scalars(
                select(LlmModel).where(
                    LlmModel.version == 1,
                    LlmModel.model_id.in_(model_ids),
                )
            )
        ).all()
        existing_by_id = {model.model_id: model for model in existing_models}
        synced_models: list[LlmModel] = []

        for model_id, provider_model in models_by_id.items():
            is_embedding = _is_embedding_model(model_id)
            model = existing_by_id.get(model_id)
            if model is None:
                capabilities = {"embeddings": True} if is_embedding else {}
                model = LlmModel(
                    model_id=model_id,
                    version=1,
                    name=provider_model["name"],
                    is_active=True,
                    input_price_per_1k=Decimal("0"),
                    output_price_per_1k=Decimal("0"),
                    capabilities=capabilities,
                )
                session.add(model)
                created_count += 1
            else:
                if not model.is_active:
                    activated_count += 1
                model.name = provider_model["name"]
                model.is_active = True
                if model.input_price_per_1k is None:
                    model.input_price_per_1k = Decimal("0")
                if model.output_price_per_1k is None:
                    model.output_price_per_1k = Decimal("0")
                if is_embedding:
                    capabilities = dict(model.capabilities or {})
                    capabilities["embeddings"] = True
                    model.capabilities = capabilities
            synced_models.append(model)

        await session.flush()

        return LlmModelsSyncResponse(
            items=[
                LlmModelRead(
                    model_id=model.model_id,
                    version=model.version,
                    name=model.name,
                    input_price_per_1k=model.input_price_per_1k,
                    output_price_per_1k=model.output_price_per_1k,
                    long_context_threshold_tokens=model.long_context_threshold_tokens,
                    long_context_input_price_per_1k=model.long_context_input_price_per_1k,
                    long_context_output_price_per_1k=model.long_context_output_price_per_1k,
                    capabilities=model.capabilities,
                )
                for model in synced_models
            ],
            created_count=created_count,
            activated_count=activated_count,
        )
