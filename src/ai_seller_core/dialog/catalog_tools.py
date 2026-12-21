"""Read-only catalog tools; all project/session scope comes from the runtime."""

import hashlib

from pydantic import Field, field_validator
from sqlalchemy import select

from ai_seller_core.catalog.schemas import ProductFilters
from ai_seller_core.dialog.provider_errors import LLMProviderAmbiguousError, LLMProviderCallError
from ai_seller_core.dialog.provider_service import (
    ProviderConfigurationError,
    run_billed_embedding_call,
)
from ai_seller_core.dialog.tool_executor import (
    DEFAULT_TOOL_REGISTRY,
    DatabaseToolAuditSink,
    RegisteredToolExecutor,
    StrictToolArguments,
    ToolDefinition,
    ToolExecutionError,
    ToolRegistry,
)
from ai_seller_core.persistence import catalog_search
from ai_seller_core.persistence.billing_service import BillingOperationError
from ai_seller_core.persistence.catalog_models import Product
from ai_seller_core.persistence.catalog_upload_service import CatalogUploadError
from ai_seller_core.persistence.entitlements_service import EntitlementAccessError
from ai_seller_core.persistence.models import AgentTestSession, DialogSession, Project
from ai_seller_core.persistence.search_index import SearchIndexOperationError
from ai_seller_core.persistence.usage_service import PricingConfigurationError


class SearchProductsArguments(StrictToolArguments):
    query: str = Field(min_length=1, max_length=4000)
    filters: ProductFilters = Field(default_factory=ProductFilters)
    top_k: int = Field(default=5, ge=1, le=10)

    @field_validator("query")
    @classmethod
    def nonblank(cls, value):
        if not value.strip():
            raise ValueError("Query must not be blank")
        return value.strip()


class GetProductArguments(StrictToolArguments):
    product_id: str = Field(
        pattern=r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{4}-[0-9a-fA-F]{12}$"
    )


async def require_catalog_tool_session(session, context):
    project = await session.scalar(
        select(Project.id).where(
            Project.id == context.project_id,
            Project.status == "active",
        )
    )
    dialog = await session.scalar(
        select(DialogSession.id).where(
            DialogSession.project_id == context.project_id,
            DialogSession.id == context.session_id,
            DialogSession.state == "active",
        )
    )
    test = (
        await session.scalar(
            select(AgentTestSession.id).where(
                AgentTestSession.project_id == context.project_id,
                AgentTestSession.id == context.session_id,
                AgentTestSession.is_paused.is_(False),
            )
        )
        if dialog is None
        else None
    )
    if project is None or (dialog is None and test is None):
        raise ToolExecutionError("Catalog tool session scope is invalid")


def build_catalog_tool_executor(
    *, session_factory, embedding_provider_factory, search_index, registry=None
):
    registry = registry or ToolRegistry()
    register_catalog_tools(
        registry,
        session_factory=session_factory,
        embedding_provider_factory=embedding_provider_factory,
        search_index=search_index,
    )
    return RegisteredToolExecutor(registry, audit_sink=DatabaseToolAuditSink(session_factory))


def register_catalog_tools(registry, *, session_factory, embedding_provider_factory, search_index):
    async def ready(context):
        async with session_factory() as session:
            try:
                source, _, _ = await catalog_search.catalog_context(session, context.project_id)
            except CatalogUploadError:
                return False
            if source is None:
                return False
            # SQL cards and exact SKU matching also work while Meilisearch is unavailable.
            query = (
                catalog_search.product_query(
                    context.project_id,
                    source,
                    ProductFilters(),
                )
                .with_only_columns(Product.id)
                .limit(1)
            )
            return await session.scalar(query) is not None

    async def lookup(context, arguments):
        async with session_factory() as session:
            await require_catalog_tool_session(session, context)
            card = await catalog_search.get_product(
                session,
                context.project_id,
                arguments["product_id"],
                tool=True,
            )
        return catalog_search.result_envelope([card] if card else [], tool=True)

    async def search(context, arguments):
        async with session_factory() as session:
            await require_catalog_tool_session(session, context)
            _, _, generation = await catalog_search.catalog_context(session, context.project_id)
        mode = "hybrid" if generation and generation.model_id else "keyword"

        async def embed(active, query):
            if embedding_provider_factory is None:
                raise CatalogUploadError(503, "embedding_provider_unavailable")

            async def guard(session):
                await require_catalog_tool_session(session, context)
                _, _, current = await catalog_search.catalog_context(session, context.project_id)
                if current is None or current.id != active.id:
                    raise CatalogUploadError(409, "catalog_generation_changed")

            key = hashlib.sha256(
                catalog_search.canonical(
                    [
                        context.project_id,
                        context.session_id,
                        context.call_id,
                        active.id,
                        query,
                    ]
                ).encode()
            ).hexdigest()
            billed = await run_billed_embedding_call(
                session_factory,
                provider=embedding_provider_factory(active.model_id),
                account_id=None,
                project_id=context.project_id,
                operation_id=f"catalog-tool-search:{key}",
                model_id=active.model_id,
                price_version=None,
                texts=[query],
                before_reserve=guard,
            )
            if len(billed.response.vectors) != 1:
                raise CatalogUploadError(409, "query_embedding_dimension_invalid")
            return list(billed.response.vectors[0])

        try:
            return await catalog_search.search_products(
                session_factory,
                search_index,
                context.project_id,
                arguments["query"],
                ProductFilters.model_validate(arguments.get("filters", {})),
                top_k=arguments.get("top_k", 5),
                mode=mode,
                embedding=embed,
                tool=True,
            )
        except (
            CatalogUploadError,
            SearchIndexOperationError,
            LLMProviderAmbiguousError,
            LLMProviderCallError,
            BillingOperationError,
            EntitlementAccessError,
            ProviderConfigurationError,
            PricingConfigurationError,
        ) as error:
            return catalog_search.result_envelope(
                [],
                outcome="unavailable",
                tool=True,
                error_code=error.code
                if isinstance(error, CatalogUploadError)
                else "search_unavailable",
            )

    for name, description, model, handler in (
        (
            "search_products",
            "Найти товары в каталоге проекта; цены и наличие подтверждает сервер.",
            SearchProductsArguments,
            search,
        ),
        (
            "get_product",
            "Получить карточку товара и свежесть цены и наличия из каталога проекта.",
            GetProductArguments,
            lookup,
        ),
    ):
        registry.register(
            ToolDefinition(
                name=name,
                description=description,
                arguments_model=model,
                handler=handler,
                timeout_seconds=30,
                max_result_bytes=32_768,
                readiness=ready,
            )
        )


async def _unconfigured(_context, _arguments):
    raise ToolExecutionError("Catalog tool runtime is not configured")


for _name, _model, _description in (
    (
        "search_products",
        SearchProductsArguments,
        "Поиск товаров с проверкой цены и наличия сервером.",
    ),
    ("get_product", GetProductArguments, "Карточка товара и актуальность коммерческих данных."),
):
    DEFAULT_TOOL_REGISTRY.register(
        ToolDefinition(
            name=_name,
            description=_description,
            arguments_model=_model,
            handler=_unconfigured,
            timeout_seconds=30,
            max_result_bytes=32_768,
        )
    )
