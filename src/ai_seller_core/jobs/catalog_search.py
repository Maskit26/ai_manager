"""Durable paid catalog search, using existing jobs and embedding billing."""

import hashlib
from datetime import UTC, datetime, timedelta
from uuid import uuid4

from sqlalchemy import func, select

from ai_seller_core.catalog.schemas import ProductFilters
from ai_seller_core.dialog.provider_errors import LLMProviderAmbiguousError, LLMProviderCallError
from ai_seller_core.dialog.provider_service import (
    ProviderConfigurationError,
    run_billed_embedding_call,
)
from ai_seller_core.jobs.context import job_execution, require_job_lease
from ai_seller_core.jobs.repository import enqueue_job
from ai_seller_core.persistence import catalog_search
from ai_seller_core.persistence.billing_service import (
    BillingOperationError,
    ReservationAlreadyClaimedError,
)
from ai_seller_core.persistence.catalog_upload_service import CatalogUploadError
from ai_seller_core.persistence.entitlements_service import EntitlementAccessError, check_access
from ai_seller_core.persistence.idempotency_service import execute_idempotently
from ai_seller_core.persistence.models import BackgroundJob, Project
from ai_seller_core.persistence.safe_json import redact_sensitive_data
from ai_seller_core.persistence.usage_service import PricingConfigurationError


async def request_search(session, principal, project_id, body, key, config, search_index):
    project = await session.scalar(
        select(Project).where(Project.id == project_id).with_for_update()
    )

    async def action():
        if search_index is None:
            raise CatalogUploadError(503, "search_unavailable")
        source, _, generation = await catalog_search.catalog_context(session, project_id)
        catalog_search.validate_filters(body.filters, source, config)
        if generation is None or not generation.model_id:
            raise CatalogUploadError(409, "catalog_embeddings_not_configured")
        count = await session.scalar(
            select(func.count())
            .select_from(BackgroundJob)
            .where(
                BackgroundJob.project_id == project_id,
                BackgroundJob.kind == "catalog_search_query",
                BackgroundJob.payload["requested_by"].astext == principal.user_id,
                BackgroundJob.created_at > datetime.now(UTC) - timedelta(minutes=1),
            )
        )
        if count >= 10:
            raise CatalogUploadError(429, "catalog_search_rate_limited")
        await check_access(
            session, account_id=project.account_id, project_id=project_id, action="llm_call"
        )
        data = body.model_dump(mode="json")
        # Typed Decimal bounds must survive privacy masking of free text.
        data["query"] = redact_sensitive_data(data["query"], mask_personal_data=True)
        data["filters"]["attributes"] = redact_sensitive_data(
            data["filters"]["attributes"], mask_personal_data=True
        )
        job = await enqueue_job(
            session,
            project_id=project_id,
            queue="catalog_search",
            kind="catalog_search_query",
            payload={
                **data,
                "requested_by": principal.user_id,
                "requested_generation_id": generation.id,
            },
            idempotency_key="catalog-search:" + str(uuid4()),
            correlation_id=str(uuid4()),
        )
        return {"operation_id": job.id}

    return (
        await execute_idempotently(
            session,
            scope=f"account:{project.account_id}",
            operation="catalog-search:"
            + hashlib.sha256(f"{project_id}:{principal.user_id}".encode()).hexdigest(),
            key=key,
            request_data=body.model_dump(mode="json") | {"requested_by": principal.user_id},
            action=action,
        )
    )[0]


def build_catalog_search_handler(*, session_factory, embedding_provider_factory, search_index):
    async def handle(payload):
        context = job_execution.get()
        if context is None:
            raise RuntimeError("Search requires a trusted worker lease")
        project_id = payload["project_id"]
        async with session_factory() as session, session.begin():
            job = await require_job_lease(session, project_id=project_id, context=context)
            if job.payload.get("catalog_search_result") is not None:
                return
            data = dict(job.payload)

        async def embed(generation, query):
            if generation.id != data["requested_generation_id"]:
                raise CatalogUploadError(409, "catalog_generation_changed")
            if data.get("query_embedding_error"):
                raise CatalogUploadError(409, data["query_embedding_error"])
            if data.get("query_vector") is not None:
                return data["query_vector"]
            if embedding_provider_factory is None:
                raise CatalogUploadError(503, "embedding_provider_unavailable")

            async def guard(session):
                await require_job_lease(session, project_id=project_id, context=context)
                _, _, current = await catalog_search.catalog_context(session, project_id)
                if current is None or current.id != generation.id:
                    raise CatalogUploadError(409, "catalog_generation_changed")

            async def save(session, response):
                job = await session.scalar(
                    select(BackgroundJob)
                    .where(
                        BackgroundJob.id == context.id,
                        BackgroundJob.project_id == project_id,
                    )
                    .with_for_update()
                )
                valid = len(response.vectors) == 1 and catalog_search.valid_query_vector(
                    response.vectors[0], generation.dimension
                )
                job.payload = {
                    **job.payload,
                    "query_vector": list(response.vectors[0]) if valid else None,
                    "query_embedding_error": None if valid else "query_embedding_dimension_invalid",
                }

            billed = await run_billed_embedding_call(
                session_factory,
                provider=embedding_provider_factory(generation.model_id),
                account_id=None,
                project_id=project_id,
                operation_id=f"catalog-search:{context.id}",
                model_id=generation.model_id,
                price_version=None,
                texts=[query],
                before_reserve=guard,
                persist_response=save,
            )
            if len(billed.response.vectors) != 1:
                raise CatalogUploadError(409, "query_embedding_dimension_invalid")
            return list(billed.response.vectors[0])

        try:
            result = await catalog_search.search_products(
                session_factory,
                search_index,
                project_id,
                data["query"],
                ProductFilters.model_validate(data["filters"]),
                top_k=data["top_k"],
                mode=data["mode"],
                embedding=embed,
            )
            stored = {
                "product_ids": [card["id"] for card in result["products"]],
                "generation_id": result["generation_id"],
                "outcome": result["outcome"],
                "error_code": None,
            }
        except (
            CatalogUploadError,
            LLMProviderAmbiguousError,
            LLMProviderCallError,
            BillingOperationError,
            EntitlementAccessError,
            ProviderConfigurationError,
            PricingConfigurationError,
        ) as error:
            stored = {
                "product_ids": [],
                "outcome": "unavailable",
                "generation_id": None,
                "error_code": error.code
                if isinstance(error, CatalogUploadError)
                else "embedding_ambiguous"
                if isinstance(error, LLMProviderAmbiguousError)
                else "embedding_reconciliation_required"
                if isinstance(error, ReservationAlreadyClaimedError)
                else "embedding_preflight_failed",
            }
        async with session_factory() as session, session.begin():
            job = await require_job_lease(session, project_id=project_id, context=context)
            job.payload = {**job.payload, "catalog_search_result": stored}

    return handle


async def operation_search_result(session, job):
    stored = job.payload.get("catalog_search_result")
    if stored is None:
        return None
    if stored.get("error_code"):
        return catalog_search.result_envelope(
            [], outcome="unavailable", error_code=stored["error_code"]
        )
    source, settings, generation = await catalog_search.catalog_context(session, job.project_id)
    if stored.get("generation_id") and (
        generation is None or generation.id != stored["generation_id"]
    ):
        return catalog_search.result_envelope(
            [], outcome="unavailable", error_code="catalog_generation_changed"
        )
    filters = ProductFilters.model_validate(job.payload["filters"])
    catalog_search.validate_filters(filters, source)
    ids = stored["product_ids"]
    products = list(
        (
            await session.scalars(
                catalog_search.product_query(job.project_id, source, filters).where(
                    catalog_search.Product.id.in_(ids)
                )
            )
        ).all()
    )
    by_id = {product.id: product for product in products}
    ordered = [by_id[identifier] for identifier in ids if identifier in by_id]
    return catalog_search.result_envelope(
        await catalog_search.cards(session, ordered, settings),
        generation_id=stored.get("generation_id"),
    )
