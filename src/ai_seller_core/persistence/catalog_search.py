"""Project-scoped catalog reads; search IDs never authorize commercial facts."""

from __future__ import annotations

import base64
import hashlib
import json
import math
from datetime import UTC, datetime, timedelta
from decimal import Decimal

from sqlalchemy import case, func, select
from sqlalchemy.dialects.postgresql import insert

from ai_seller_core.catalog.schemas import ProductFilters
from ai_seller_core.core.config import get_settings
from ai_seller_core.persistence.catalog_models import CatalogSource, Product
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogGeneration,
    CatalogSearchRateLimit,
    CatalogSettings,
)
from ai_seller_core.persistence.catalog_upload_service import CatalogUploadError
from ai_seller_core.persistence.models import Project
from ai_seller_core.persistence.safe_json import redact_sensitive_data


def canonical(value):
    return json.dumps(
        value, sort_keys=True, ensure_ascii=False, separators=(",", ":"), allow_nan=False
    )


async def admit_keyword_search(session, project_id, user_id):
    """Atomic across API processes; retains no query text or append-only request log."""
    row = CatalogSearchRateLimit
    expired = row.window_started_at <= func.now() - timedelta(seconds=60)
    statement = (
        insert(row)
        .values(
            project_id=project_id, user_id=user_id, window_started_at=func.now(), request_count=1
        )
        .on_conflict_do_update(
            index_elements=[row.project_id, row.user_id],
            set_={
                "window_started_at": case((expired, func.now()), else_=row.window_started_at),
                "request_count": case((expired, 1), else_=row.request_count + 1),
            },
            where=expired | (row.request_count < 60),
        )
        .returning(row.request_count)
    )
    if await session.scalar(statement) is None:
        raise CatalogUploadError(429, "catalog_search_rate_limited")


def valid_query_vector(vector, dimension):
    return (
        isinstance(vector, (list, tuple))
        and len(vector) == dimension
        and any(vector)
        and all(
            not isinstance(value, bool) and isinstance(value, (int, float)) and math.isfinite(value)
            for value in vector
        )
    )


async def catalog_context(session, project_id):
    project = await session.scalar(select(Project).where(Project.id == project_id))
    if project is None or project.status != "active":
        raise CatalogUploadError(409, "project_not_active")
    source = await session.scalar(
        select(CatalogSource).where(
            CatalogSource.project_id == project_id,
            CatalogSource.is_authoritative.is_(True),
            CatalogSource.status == "active",
        )
    )
    settings = await session.scalar(
        select(CatalogSettings).where(CatalogSettings.project_id == project_id)
    )
    generation = (
        await session.scalar(
            select(CatalogGeneration).where(
                CatalogGeneration.project_id == project_id,
                CatalogGeneration.id == settings.active_generation_id,
                CatalogGeneration.status == "active",
            )
        )
        if settings and settings.active_generation_id
        else None
    )
    return source, settings, generation


def validate_filters(filters, source, config=None):
    config = config or get_settings()
    declared = set(source.mapping.get("attributes", [])) if source else set()
    allowed = declared & set(config.meilisearch_filterable_product_attributes)
    if set(filters.attributes) - allowed:
        raise CatalogUploadError(422, "attribute_filter_not_allowed")


def product_query(project_id, source, filters, *, status="active"):
    query = (
        select(Product)
        .join(
            CatalogSource,
            (
                (CatalogSource.project_id == Product.project_id)
                & (CatalogSource.id == Product.source_id)
            ),
        )
        .join(Project, Project.id == Product.project_id)
        .where(
            Product.project_id == project_id,
            Product.source_id == (source.id if source else None),
            CatalogSource.is_authoritative.is_(True),
            CatalogSource.status == "active",
            Project.status == "active",
        )
    )
    if status != "all":
        query = query.where(Product.status == status)
    if filters.category is not None:
        query = query.where(Product.category == filters.category)
    if filters.currency is not None:
        query = query.where(Product.currency == filters.currency)
    if filters.price_min is not None:
        query = query.where(Product.price >= Decimal(filters.price_min))
    if filters.price_max is not None:
        query = query.where(Product.price <= Decimal(filters.price_max))
    if filters.in_stock is not None:
        available = case((Product.stock.is_not(None), Product.stock > 0), else_=Product.in_stock)
        query = query.where(available == filters.in_stock)
    for key, value in filters.attributes.items():
        query = query.where(Product.attributes[key].astext == value)
    return query


def freshness(product, field, settings, now):
    confirmed = getattr(product, f"{field}_confirmed_at")
    as_of = getattr(product, f"{field}_source_as_of")
    valid_until = getattr(product, f"{field}_valid_until")
    ttl = getattr(settings, f"{field}_ttl_seconds", None)
    deadlines = [valid_until] if valid_until else []
    if ttl and (as_of or confirmed):
        deadlines.append((as_of or confirmed) + timedelta(seconds=ttl))
    expires = min(deadlines) if deadlines else None
    present = (
        product.price is not None
        if field == "price"
        else (product.stock is not None or product.in_stock is not None)
    )
    state = (
        "unknown"
        if not present or confirmed is None
        else ("expired" if expires is not None and expires <= now else "source_current")
    )

    def iso(value):
        return value.isoformat() if value is not None else None

    return {
        "state": state,
        "confirmed_at": iso(confirmed),
        "source_as_of": iso(as_of),
        "source_valid_until": iso(valid_until),
        "expires_at": iso(expires),
        "import_id": getattr(product, f"{field}_import_id"),
    }


def product_card(product, settings, *, tool=False):
    now = datetime.now(UTC)
    fields = (
        "id",
        "external_id",
        "sku",
        "name",
        "description",
        "brand",
        "category",
        "attributes",
        "currency",
        "images",
        "url",
        "parent_product_id",
        "unit",
        "status",
        "version",
    )
    card = {field: getattr(product, field) for field in fields}
    for field in ("price", "old_price", "stock", "min_order_quantity", "package_multiple"):
        value = getattr(product, field)
        card[field] = format(value, "f") if value is not None else None
    card["in_stock"] = product.stock > 0 if product.stock is not None else product.in_stock
    card["source_id"] = product.source_id
    card["last_seen_import_id"] = product.last_seen_import_id
    card["freshness"] = {
        field: freshness(product, field, settings, now) for field in ("price", "stock")
    }
    card["variants"] = []
    card["authoritative_fields"] = ["id", "sku", "name", "category", "attributes"]
    if card["freshness"]["price"]["state"] == "source_current":
        card["authoritative_fields"] += ["price", "currency"]
        if product.old_price is not None:
            card["authoritative_fields"].append("old_price")
    elif tool:
        card["price"] = card["old_price"] = None
    if card["freshness"]["stock"]["state"] == "source_current":
        card["authoritative_fields"].append("in_stock")
        if product.stock is not None:
            card["authoritative_fields"].append("stock")
    elif tool:
        card["stock"] = card["in_stock"] = None
    card = redact_sensitive_data(card, mask_personal_data=True, preserve_commercial_numbers=True)
    if tool:
        card["description"] = (card["description"] or "")[:1200]
        card["attributes"] = {
            key: value[:200] if isinstance(value, str) else value
            for key, value in list(card["attributes"].items())[:32]
        }
        card["images"] = card["images"][:3]
    return card


async def cards(session, products, settings, *, tool=False):
    output = [product_card(product, settings, tool=tool) for product in products]
    if not output:
        return output
    # One bounded query per page; no N+1 loading or unbounded variant list.
    ranked = (
        select(
            Product.id,
            Product.parent_product_id,
            Product.sku,
            Product.name,
            func.row_number()
            .over(partition_by=Product.parent_product_id, order_by=Product.id)
            .label("rank"),
        )
        .where(
            Product.project_id == products[0].project_id,
            Product.source_id == products[0].source_id,
            Product.status == "active",
            Product.parent_product_id.in_([p.id for p in products]),
        )
        .subquery()
    )
    variants = (await session.execute(select(ranked).where(ranked.c.rank <= 10))).mappings().all()
    by_id = {card["id"]: card for card in output}
    for variant in variants:
        by_id[variant["parent_product_id"]]["variants"].append(
            redact_sensitive_data(
                {key: variant[key] for key in ("id", "sku", "name")}, mask_personal_data=True
            )
        )
    return output


async def get_product(session, project_id, product_id, *, tool=False):
    source, settings, _ = await catalog_context(session, project_id)
    product = await session.scalar(
        product_query(project_id, source, ProductFilters()).where(Product.id == product_id)
    )
    if product is None:
        return None
    return (await cards(session, [product], settings, tool=tool))[0]


async def list_products(
    session,
    project_id,
    filters,
    *,
    limit=20,
    cursor=None,
    sku=None,
    status="active",
    parent_product_id=None,
    config=None,
):
    source, settings, _ = await catalog_context(session, project_id)
    validate_filters(filters, source, config)
    binding = hashlib.sha256(
        canonical(
            [
                project_id,
                source.id if source else None,
                settings.catalog_revision if settings else 0,
                filters.model_dump(),
                sku,
                status,
                parent_product_id,
            ]
        ).encode()
    ).hexdigest()
    query = product_query(project_id, source, filters, status=status)
    if sku is not None:
        query = query.where(func.lower(Product.sku) == func.lower(sku.strip()))
    if parent_product_id is not None:
        query = query.where(Product.parent_product_id == parent_product_id)
    if cursor:
        try:
            value = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
            if set(value) != {"id", "binding"} or not isinstance(value["id"], str):
                raise ValueError
            if value["binding"] != binding:
                raise CatalogUploadError(409, "cursor_context_changed")
            query = query.where(Product.id > value["id"])
        except (ValueError, KeyError, TypeError):
            raise CatalogUploadError(422, "invalid_cursor") from None
    rows = list((await session.scalars(query.order_by(Product.id).limit(limit + 1))).all())
    next_cursor = (
        base64.urlsafe_b64encode(canonical({"id": rows[limit - 1].id, "binding": binding}).encode())
        .decode()
        .rstrip("=")
        if len(rows) > limit
        else None
    )
    return {"items": await cards(session, rows[:limit], settings), "next_cursor": next_cursor}


def result_envelope(products, *, outcome=None, generation_id=None, tool=False, error_code=None):
    result = {
        "products": list(products),
        "outcome": outcome
        or ("not_found" if not products else "found" if len(products) == 1 else "ambiguous"),
        "authoritative_fields": [],
        "as_of": datetime.now(UTC).isoformat(),
        "generation_id": generation_id,
        "error_code": error_code,
    }
    while True:
        result["authoritative_fields"] = [
            f"products.{i}.{field}"
            for i, card in enumerate(result["products"])
            for field in card["authoritative_fields"]
        ]
        if not tool or len(canonical(result).encode()) <= 32_768:
            break
        if not result["products"]:
            raise CatalogUploadError(503, "tool_result_too_large")
        if len(result["products"]) == 1:
            card = result["products"][0]
            if card.get("description"):
                card["description"] = card["description"][: len(card["description"]) // 2]
                continue
            optional_list = next((name for name in ("variants", "images") if card.get(name)), None)
            if optional_list:
                card[optional_list].pop()
                continue
            if card.get("attributes"):
                card["attributes"].popitem()
                continue
            if card.get("url"):
                card["url"] = None
                continue
        result["products"].pop()
        if not result["products"]:
            result["outcome"], result["error_code"] = "unavailable", "tool_result_too_large"
    return result


async def search_products(
    factory,
    index,
    project_id,
    query,
    filters,
    *,
    top_k=5,
    mode="keyword",
    query_vector=None,
    embedding=None,
    tool=False,
    config=None,
    cursor=None,
    paginate=False,
):
    query = query.strip()
    async with factory() as session:
        source, settings, generation = await catalog_context(session, project_id)
        validate_filters(filters, source, config)
        binding = hashlib.sha256(
            canonical(
                [
                    project_id,
                    source.id if source else None,
                    generation.id if generation else None,
                    settings.catalog_revision if settings else 0,
                    query,
                    filters.model_dump(),
                ]
            ).encode()
        ).hexdigest()
        offset, kind = 0, None
        if cursor:
            try:
                value = json.loads(base64.urlsafe_b64decode(cursor + "=" * (-len(cursor) % 4)))
                if (
                    set(value) != {"offset", "kind", "binding"}
                    or type(value["offset"]) is not int
                    or not 0 < value["offset"] < 1000
                    or value["kind"] not in {"sku", "ranked"}
                ):
                    raise ValueError
                if value["binding"] != binding:
                    raise CatalogUploadError(409, "cursor_context_changed")
                offset, kind = value["offset"], value["kind"]
            except (ValueError, KeyError, TypeError):
                raise CatalogUploadError(422, "invalid_cursor") from None

        def finish(products, *, next_offset=None, cursor_kind="ranked", ambiguous=False):
            result = result_envelope(
                products,
                outcome="ambiguous" if ambiguous else None,
                generation_id=generation.id if generation else None,
                tool=tool,
            )
            if paginate:
                result["next_cursor"] = (
                    base64.urlsafe_b64encode(
                        canonical(
                            {
                                "offset": next_offset,
                                "kind": cursor_kind,
                                "binding": binding,
                            }
                        ).encode()
                    )
                    .decode()
                    .rstrip("=")
                    if next_offset is not None and next_offset < 1000
                    else None
                )
            return result

        exact = list(
            (
                await session.scalars(
                    product_query(project_id, source, filters)
                    .where(
                        func.lower(Product.sku) == func.lower(query),
                    )
                    .order_by(Product.id)
                    .offset(offset if kind == "sku" else 0)
                    .limit(top_k + 1)
                )
            ).all()
        )
        if kind != "ranked" and (exact or kind == "sku"):
            return finish(
                await cards(session, exact[:top_k], settings, tool=tool),
                next_offset=offset + top_k if len(exact) > top_k else None,
                cursor_kind="sku",
                ambiguous=len(exact) > 1,
            )
    query = redact_sensitive_data(query, mask_personal_data=True)
    if index is None:
        raise CatalogUploadError(503, "search_unavailable")
    if generation is None:
        raise CatalogUploadError(409, "catalog_generation_unavailable")
    if generation.search_integrity_status in {"mismatch", "unavailable"}:
        raise CatalogUploadError(503, "catalog_index_unhealthy")
    if mode != "keyword":
        if not generation.model_id or not generation.dimension:
            raise CatalogUploadError(409, "catalog_embeddings_not_configured")
        dimension = await index.require_embedding_space(
            model_id=generation.model_id,
            model_version=generation.model_version,
            index=index.products,
        )
        if dimension != generation.dimension:
            raise CatalogUploadError(409, "catalog_embedding_space_changed")
        if query_vector is None:
            query_vector = await embedding(generation, query) if embedding else None
        if not valid_query_vector(query_vector, generation.dimension):
            raise CatalogUploadError(409, "query_embedding_dimension_invalid")
    ids, seen = [], set()
    index_lag = settings is not None and generation.target_revision != settings.catalog_revision
    # Refill after SQL revalidation; never treat stale index filters as final business facts.
    start_offset = offset
    for offset in range(start_offset, 1000, 100):
        batch_size = min(100, 1000 - offset)
        points = await index.search_catalog_documents(
            project_id=project_id,
            generation_id=generation.id,
            query=query,
            filters={} if index_lag else filters.model_dump(),
            vector=query_vector,
            mode=mode,
            model_id=generation.model_id,
            model_version=generation.model_version,
            limit=batch_size,
            offset=offset,
        )
        if not points:
            break
        ranked_ids = [identifier for identifier, _ in points if identifier not in seen]
        seen.update(ranked_ids)
        async with factory() as session:
            current_source, current_settings, current_generation = await catalog_context(
                session, project_id
            )
            if current_generation is None or current_generation.id != generation.id:
                raise CatalogUploadError(409, "catalog_generation_changed")
            validate_filters(filters, current_source, config)
            rows = list(
                (
                    await session.scalars(
                        product_query(project_id, current_source, filters).where(
                            Product.id.in_(ranked_ids),
                        )
                    )
                ).all()
            )
            by_id = {row.id: row for row in rows}
            selected = [by_id[identifier] for identifier in ranked_ids if identifier in by_id]
            selected_cards = await cards(session, selected, current_settings, tool=tool)
            if paginate:
                by_id = {card["id"]: card for card in selected_cards}
                for position, (identifier, _) in enumerate(points):
                    if identifier not in by_id:
                        continue
                    ids.append(by_id.pop(identifier))
                    if len(ids) >= top_k:
                        more = position + 1 < len(points) or len(points) == batch_size
                        return finish(
                            ids,
                            next_offset=offset + position + 1 if more else None,
                            ambiguous=len(ids) > 1 or bool(by_id),
                        )
            else:
                ids.extend(selected_cards)
        if len(ids) >= top_k or len(points) < batch_size:
            break
    if not ids and index_lag:
        raise CatalogUploadError(503, "catalog_index_updating")
    return finish(ids[:top_k], ambiguous=len(ids) > 1)
