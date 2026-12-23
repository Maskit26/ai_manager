from __future__ import annotations

from decimal import Decimal
from typing import Literal

import httpx
from fastapi import APIRouter, HTTPException, status
from sqlalchemy import select

from ai_seller_core.api.dependencies import BillingReader, DatabaseSession, PlatformAdmin
from ai_seller_core.api.v1.schemas import (
    COMMON_ERROR_RESPONSES,
    LlmAdminModelRead,
    LlmAdminModelsResponse,
    LlmModelCapabilitiesUpdateRequest,
    LlmModelPricingUpdateRequest,
    LlmModelRead,
    LlmModelsResponse,
    LlmModelsSyncResponse,
    ProviderModelRead,
    ProviderModelsResponse,
)
from ai_seller_core.core.config import get_settings
from ai_seller_core.dialog.model_contract import infer_model_capabilities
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


@router.get(
    "/admin/models",
    response_model=LlmAdminModelsResponse,
    summary="Получить каталог моделей платформы",
    description=(
        "Только platform admin. Возвращает все версии моделей, включая неактивные "
        "модели без тарифа и полученные от провайдера метаданные."
    ),
)
async def list_admin_llm_models(
    session: DatabaseSession,
    _principal: PlatformAdmin,
) -> LlmAdminModelsResponse:
    async with session.begin():
        models = list(
            (
                await session.scalars(
                    select(LlmModel).order_by(LlmModel.model_id, LlmModel.version)
                )
            ).all()
        )
    models.sort(key=lambda model: (model.model_id, model.version))
    return LlmAdminModelsResponse(items=[_admin_model_read(model) for model in models])


@router.put(
    "/admin/models/pricing",
    response_model=LlmAdminModelRead,
    summary="Установить версионируемый тариф модели в Dancoin",
    description=(
        "Только platform admin. Создаёт новую ценовую версию при изменении ставки. "
        "0 означает бесплатную модель; -1 означает незаданную ставку и оставляет "
        "версию неактивной, поэтому она не показывается tenant-ам."
    ),
)
async def update_llm_model_pricing(
    body: LlmModelPricingUpdateRequest,
    session: DatabaseSession,
    _principal: PlatformAdmin,
) -> LlmAdminModelRead:
    activate = _validate_price_request(body)
    model_id = body.model_id.strip()
    fields = {
        "input_price_per_1k": body.input_price_per_1k,
        "output_price_per_1k": body.output_price_per_1k,
        "long_context_threshold_tokens": body.long_context_threshold_tokens,
        "long_context_input_price_per_1k": body.long_context_input_price_per_1k,
        "long_context_output_price_per_1k": body.long_context_output_price_per_1k,
    }

    async with session.begin():
        models = list(
            (
                await session.scalars(
                    select(LlmModel)
                    .where(LlmModel.model_id == model_id)
                    .order_by(LlmModel.version.desc())
                    .with_for_update()
                )
            ).all()
        )
        models.sort(key=lambda model: model.version, reverse=True)
        if not models:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Model is not synchronized",
            )

        latest = models[0]
        prices_unchanged = all(getattr(latest, field) == value for field, value in fields.items())
        if prices_unchanged and latest.is_active == activate:
            result = latest
        elif prices_unchanged:
            for model in models:
                model.is_active = model is latest and activate
            result = latest
        else:
            for model in models:
                model.is_active = False
            result = LlmModel(
                model_id=latest.model_id,
                version=max(model.version for model in models) + 1,
                name=latest.name,
                is_active=activate,
                capabilities=dict(latest.capabilities or {}),
                provider_metadata=dict(latest.provider_metadata or {}),
                **fields,
            )
            session.add(result)
        await session.flush()

    return _admin_model_read(result)


@router.patch(
    "/admin/models/capabilities",
    response_model=LlmAdminModelRead,
    summary="Обновить известные возможности модели",
    description=(
        "Только platform admin. Переданные значения обновляют capabilities последней "
        "версии; null удаляет значение и означает, что оно не проверено."
    ),
)
async def update_llm_model_capabilities(
    body: LlmModelCapabilitiesUpdateRequest,
    session: DatabaseSession,
    _principal: PlatformAdmin,
) -> LlmAdminModelRead:
    if not body.model_id.strip():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="model_id must not be empty",
        )
    allowed_fields = {
        "temperature",
        "tools",
        "embeddings",
        "context_window_tokens",
    }
    if set(body.capabilities) - allowed_fields:
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Unsupported capability field",
        )
    for key, value in body.capabilities.items():
        if key == "context_window_tokens":
            if value is not None and (
                isinstance(value, bool) or not isinstance(value, int) or value < 1
            ):
                raise HTTPException(
                    status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                    detail="context_window_tokens must be a positive integer or null",
                )
        elif value is not None and not isinstance(value, bool):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail=f"{key} must be a boolean or null",
            )

    async with session.begin():
        models = list(
            (
                await session.scalars(
                    select(LlmModel)
                    .where(LlmModel.model_id == body.model_id.strip())
                    .order_by(LlmModel.version.desc())
                    .with_for_update()
                )
            ).all()
        )
        models.sort(key=lambda model: model.version, reverse=True)
        if not models:
            raise HTTPException(
                status_code=status.HTTP_404_NOT_FOUND,
                detail="Model is not synchronized",
            )
        model = models[0]
        capabilities = dict(model.capabilities or {})
        for key, value in body.capabilities.items():
            if value is None:
                capabilities.pop(key, None)
            else:
                capabilities[key] = value
        model.capabilities = capabilities
        await session.flush()

    return _admin_model_read(model)


async def _list_configured_provider_models() -> list[dict[str, object]]:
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
            tool_protocol=settings.llm_tool_protocol,
            structured_output_format=settings.llm_structured_output_format,
            token_counter_protocol=settings.llm_token_counter_protocol,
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


def _model_read(model: LlmModel) -> LlmModelRead:
    return LlmModelRead(
        model_id=model.model_id,
        version=model.version,
        name=model.name,
        input_price_per_1k=model.input_price_per_1k,
        output_price_per_1k=model.output_price_per_1k,
        long_context_threshold_tokens=model.long_context_threshold_tokens,
        long_context_input_price_per_1k=model.long_context_input_price_per_1k,
        long_context_output_price_per_1k=model.long_context_output_price_per_1k,
        capabilities=dict(model.capabilities or {}),
        provider_metadata=dict(model.provider_metadata or {}),
    )


def _admin_model_read(model: LlmModel) -> LlmAdminModelRead:
    return LlmAdminModelRead(
        **_model_read(model).model_dump(),
        is_active=model.is_active,
    )


def _validate_price_request(body: LlmModelPricingUpdateRequest) -> bool:
    if not body.model_id.strip():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="model_id must not be empty",
        )
    prices = (
        body.input_price_per_1k,
        body.output_price_per_1k,
        body.long_context_input_price_per_1k,
        body.long_context_output_price_per_1k,
    )
    for price in prices:
        if price is not None and (
            not price.is_finite() or price < Decimal("-1") or (price < 0 and price != Decimal("-1"))
        ):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Prices must be non-negative or exactly -1 for an unset rate",
            )

    if body.long_context_threshold_tokens is not None:
        if body.long_context_threshold_tokens < 0:
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="long_context_threshold_tokens must be non-negative",
            )
        if (
            body.long_context_input_price_per_1k is None
            or body.long_context_output_price_per_1k is None
        ):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Both long-context rates are required when a threshold is set",
            )
        long_context_priced = (
            body.long_context_input_price_per_1k >= 0 and body.long_context_output_price_per_1k >= 0
        )
    else:
        if (
            body.long_context_input_price_per_1k is not None
            or body.long_context_output_price_per_1k is not None
        ):
            raise HTTPException(
                status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
                detail="Long-context rates require a threshold",
            )
        long_context_priced = True

    return body.input_price_per_1k >= 0 and body.output_price_per_1k >= 0 and long_context_priced


@router.get(
    "/models",
    response_model=LlmModelsResponse,
    summary="Список доступных LLM-моделей",
    description=(
        "Возвращает только активные модели из каталога платформы, включая цены "
        "и capabilities. Параметр capability=embeddings оставляет только модели "
        "с явной поддержкой embeddings."
    ),
)
async def list_llm_models(
    session: DatabaseSession,
    _principal: BillingReader,
    capability: Literal["embeddings"] | None = None,
) -> LlmModelsResponse:
    async with session.begin():
        models = (
            await session.scalars(
                select(LlmModel)
                .where(LlmModel.is_active.is_(True))
                .order_by(LlmModel.model_id, LlmModel.version)
            )
        ).all()
    if capability == "embeddings":
        models = [model for model in models if model.capabilities.get("embeddings") is True]
    return LlmModelsResponse(items=[_model_read(model) for model in models])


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
        items=[
            ProviderModelRead(
                model_id=str(model["id"]),
                name=str(model["name"]),
                provider_metadata=(
                    model["provider_metadata"]
                    if isinstance(model.get("provider_metadata"), dict)
                    else {}
                ),
            )
            for model in models
        ]
    )


@router.post(
    "/models/sync",
    response_model=LlmModelsSyncResponse,
    summary="Синхронизация моделей провайдера в каталоге платформы",
    description=(
        "Только platform admin. Сохраняет модели и структурированные метаданные провайдера. "
        "Новые модели создаются неактивными со ставками -1 до назначения Dancoin-тарифа; "
        "цены и capabilities существующих моделей сохраняются."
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
    pending_count = 0

    async with session.begin():
        existing_models = (
            await session.scalars(
                select(LlmModel)
                .where(LlmModel.model_id.in_(model_ids))
                .order_by(LlmModel.model_id, LlmModel.version.desc())
            )
        ).all()
        existing_by_id: dict[str, LlmModel] = {}
        for existing in sorted(
            existing_models,
            key=lambda model: (model.model_id, model.version),
            reverse=True,
        ):
            existing_by_id.setdefault(existing.model_id, existing)
        synced_models: list[LlmModel] = []

        for model_id, provider_model in models_by_id.items():
            provider_metadata = provider_model.get("provider_metadata")
            if not isinstance(provider_metadata, dict):
                provider_metadata = {}
            advertised_capabilities = infer_model_capabilities(provider_metadata)
            is_embedding = advertised_capabilities.get("embeddings") is True or _is_embedding_model(
                model_id
            )
            if is_embedding:
                advertised_capabilities["embeddings"] = True
            model = existing_by_id.get(model_id)
            if model is None:
                capabilities = advertised_capabilities
                model = LlmModel(
                    model_id=model_id,
                    version=1,
                    name=str(provider_model["name"]),
                    is_active=False,
                    input_price_per_1k=Decimal("-1"),
                    output_price_per_1k=Decimal("-1"),
                    capabilities=capabilities,
                    provider_metadata=provider_metadata,
                )
                session.add(model)
                created_count += 1
            else:
                model.name = str(provider_model["name"])
                model.provider_metadata = provider_metadata
                capabilities = dict(model.capabilities or {})
                for key, value in advertised_capabilities.items():
                    capabilities.setdefault(key, value)
                model.capabilities = capabilities
            if not model.is_active:
                pending_count += 1
            synced_models.append(model)

        await session.flush()

        return LlmModelsSyncResponse(
            items=[_model_read(model) for model in synced_models],
            created_count=created_count,
            activated_count=0,
            pending_count=pending_count,
        )
