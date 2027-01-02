"""Read-only catalog tools; all project/session scope comes from the runtime."""

import hashlib

from pydantic import Field, field_validator

from ai_seller_core.dialog.provider_errors import LLMProviderAmbiguousError, LLMProviderCallError
from ai_seller_core.dialog.provider_service import (
    ProviderConfigurationError,
    run_billed_embedding_call,
)
from ai_seller_core.dialog.retrieval import (
    RetrievalSearchIndex,
    current_retrieval,
    reuse_retrieval,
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
from ai_seller_core.dialog.tool_executor import (
    require_project_tool_session as require_catalog_tool_session,
)
from ai_seller_core.persistence import catalog_search
from ai_seller_core.persistence.billing_service import BillingOperationError
from ai_seller_core.persistence.catalog_models import Product
from ai_seller_core.persistence.entitlements_service import EntitlementAccessError
from ai_seller_core.persistence.price_service import CatalogUploadError
from ai_seller_core.persistence.search_index import SearchIndexOperationError
from ai_seller_core.persistence.usage_service import PricingConfigurationError
from ai_seller_core.prices.schemas import ProductFilters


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
                await require_catalog_tool_session(session, context)
                source, _, _ = await catalog_search.catalog_context(session, context.project_id)
            except (CatalogUploadError, ToolExecutionError, EntitlementAccessError):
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

    async def unavailable(context, _arguments):
        async with session_factory() as session:
            await require_catalog_tool_session(session, context)
        return {"outcome": "unavailable", "error_code": "tool_not_ready"}

    async def validate_reference(context, reference):
        async with session_factory() as session:
            await require_catalog_tool_session(session, context)
            card = await catalog_search.get_product(
                session, context.project_id, reference["product_id"], tool=True
            )
        if card is None:
            return {}
        return {
            "reference_id": reference["reference_id"],
            "kind": "prices",
            "product_id": card["id"],
            "title": card.get("name", "Товар"),
            "card": card,
        }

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

            async def load_vector():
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
                retrieval = current_retrieval()
                if retrieval is not None:
                    key = retrieval.operation_id(
                        "prices", f"{context.project_id}:{context.session_id}"
                    )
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
                    budget_guard=retrieval.budget_guard_for("prices")
                    if retrieval is not None
                    else None,
                )
                if retrieval is not None:
                    retrieval.actual_cost += billed.usage_record.dancoin_cost
                if len(billed.response.vectors) != 1:
                    raise CatalogUploadError(409, "query_embedding_dimension_invalid")
                return list(billed.response.vectors[0])

            return await reuse_retrieval(
                [
                    "prices-embedding",
                    context.project_id,
                    context.session_id,
                    active.id,
                    active.model_id,
                    active.model_version,
                    " ".join(query.split()).casefold(),
                ],
                load_vector,
                source="prices-embedding",
            )

        try:
            return await catalog_search.search_products(
                session_factory,
                RetrievalSearchIndex(search_index) if search_index is not None else None,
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
                on_unavailable=unavailable,
                validate_reference=validate_reference,
            )
        )

    register_lead_preparation_tool(registry, session_factory=session_factory)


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


class LeadPreparationItem(StrictToolArguments):
    product_id: str = Field(pattern=r"^[0-9a-fA-F-]{36}$")
    quantity: str = "1"

    @field_validator("quantity", mode="before")
    @classmethod
    def positive_quantity(cls, value):
        from decimal import Decimal, InvalidOperation

        if isinstance(value, bool) or not isinstance(value, (str, int, float, Decimal)):
            raise ValueError("Invalid quantity")
        try:
            number = Decimal(str(value))
            if (
                not number.is_finite()
                or number <= 0
                or number > Decimal("999999999.999")
                or number != number.quantize(Decimal("0.001"))
            ):
                raise ValueError("Invalid quantity")
        except (InvalidOperation, ValueError):
            raise ValueError("Invalid quantity") from None
        return format(number.normalize(), "f")


class PrepareLeadArguments(StrictToolArguments):
    new_need: bool = False
    need: str = Field(min_length=1, max_length=4000)
    items: list[LeadPreparationItem] = Field(default_factory=list, max_length=50)

    @field_validator("need")
    @classmethod
    def nonblank_need(cls, value):
        if not value.strip():
            raise ValueError("Need must not be blank")
        return value.strip()


def register_lead_preparation_tool(registry, *, session_factory):
    async def ready(context):
        from ai_seller_core.core.config import get_settings

        if get_settings().secret_encryption_key is None:
            return False
        from ai_seller_core.dialog.tool_executor import current_buyer_business_run
        from ai_seller_core.persistence.customer_service import (
            CustomerCollectionError,
            _buyer_run_binding,
            customer_collection_ready,
        )

        run = current_buyer_business_run()
        if run is None or not run.is_llm_node or "prepare_lead" not in run.allowed_names:
            return False
        async with session_factory() as session, session.begin():
            try:
                _, customer, identity = await _buyer_run_binding(session, run)
                return await customer_collection_ready(
                    session,
                    project_id=context.project_id,
                    customer_id=customer.id,
                    identity_id=identity.id,
                )
            except CustomerCollectionError:
                return False

    async def prepare(context, arguments):
        from ai_seller_core.dialog.tool_executor import current_buyer_business_run
        from ai_seller_core.persistence.customer_service import (
            CustomerCollectionError,
            stage_lead_preparation,
        )

        run = current_buyer_business_run()
        if (
            run is None
            or not run.is_llm_node
            or "prepare_lead" not in run.allowed_names
            or (run.project_id, run.session_id) != (context.project_id, context.session_id)
        ):
            raise ToolExecutionError("Buyer LLM node context is required")
        async with session_factory() as session, session.begin():
            await require_catalog_tool_session(session, context)
            try:
                return await stage_lead_preparation(session, run=run, arguments=arguments)
            except CustomerCollectionError as error:
                return {"outcome": "unavailable", "error_code": error.code}

    registry.register(
        ToolDefinition(
            name="prepare_lead",
            description="Подготовить итог заявки; подтверждение выполняет покупатель.",
            arguments_model=PrepareLeadArguments,
            handler=prepare,
            readiness=ready,
            timeout_seconds=30,
        )
    )


DEFAULT_TOOL_REGISTRY.register(
    ToolDefinition(
        name="prepare_lead",
        description="Подготовить заявку для явного подтверждения покупателем.",
        arguments_model=PrepareLeadArguments,
        handler=_unconfigured,
        timeout_seconds=30,
    )
)
