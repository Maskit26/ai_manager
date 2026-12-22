"""Bounded read-only index checks inside the existing maintenance process."""

import logging
from contextlib import AsyncExitStack
from datetime import UTC, datetime, timedelta

from sqlalchemy import func, select

from ai_seller_core.persistence.catalog_models import (
    CatalogSource,
    KbChunk,
    KnowledgeGeneration,
    Product,
)
from ai_seller_core.persistence.catalog_pipeline_models import CatalogGeneration, CatalogSettings
from ai_seller_core.persistence.models import Project
from ai_seller_core.persistence.search_index import SearchIndexOperationError
from ai_seller_core.persistence.search_lifecycle import project_search_guard

logger = logging.getLogger(__name__)


async def run_maintenance(factory, search_index, *, limit=10, now=None):
    if search_index is None:
        return 0
    now = now or datetime.now(UTC)
    checked = 0
    for model in (CatalogGeneration, KnowledgeGeneration):
        async with factory() as session:
            candidates = list(
                (
                    await session.scalars(
                        select(model)
                        .join(Project, Project.id == model.project_id)
                        .where(
                            Project.status == "active",
                            model.status == "active",
                            (model.search_checked_at.is_(None))
                            | (model.search_checked_at <= now - timedelta(hours=1))
                            | (
                                model.search_integrity_status.in_(["mismatch", "unavailable"])
                                & (model.search_checked_at <= now - timedelta(minutes=10))
                            ),
                        )
                        .order_by(model.search_checked_at.asc().nulls_first(), model.id)
                        .limit(limit)
                    )
                ).all()
            )
        for generation in candidates:
            knowledge = model is KnowledgeGeneration
            async with AsyncExitStack() as barriers:
                if knowledge:
                    try:
                        await barriers.enter_async_context(
                            project_search_guard(factory, generation.project_id)
                        )
                    except SearchIndexOperationError:
                        continue
                async with factory() as session:
                    if knowledge:
                        expected = await session.scalar(
                            select(func.count())
                            .select_from(KbChunk)
                            .where(
                                KbChunk.project_id == generation.project_id,
                                KbChunk.generation_id == generation.id,
                            )
                        )
                        pending = False
                    else:
                        settings = await session.scalar(
                            select(CatalogSettings).where(
                                CatalogSettings.project_id == generation.project_id
                            )
                        )
                        if settings is None or settings.active_generation_id != generation.id:
                            continue
                        pending = settings.catalog_revision != generation.target_revision
                        expected = await session.scalar(
                            select(func.count())
                            .select_from(Product)
                            .join(
                                CatalogSource,
                                (CatalogSource.id == Product.source_id)
                                & (CatalogSource.project_id == Product.project_id),
                            )
                            .where(
                                Product.project_id == generation.project_id,
                                Product.status == "active",
                                CatalogSource.is_authoritative.is_(True),
                                CatalogSource.status == "active",
                            )
                        )
                status, error = "unknown", "catalog_revision_pending" if pending else None
                if not pending:
                    try:
                        actual = await search_index.scoped_document_count(
                            project_id=generation.project_id,
                            generation_id=generation.id,
                            knowledge=knowledge,
                        )
                        if generation.model_id:
                            dimension = await search_index.require_embedding_space(
                                model_id=generation.model_id,
                                model_version=generation.model_version,
                                index=search_index.knowledge
                                if knowledge
                                else search_index.products,
                            )
                            if dimension != generation.dimension:
                                raise SearchIndexOperationError(
                                    "Generation embedding space differs"
                                )
                        status = "ok" if actual == expected else "mismatch"
                        error = None if status == "ok" else "search_document_count_mismatch"
                    except SearchIndexOperationError:
                        status, error = "unavailable", "search_index_unavailable"
                async with factory() as session, session.begin():
                    active = await session.scalar(
                        select(Project.id)
                        .where(Project.id == generation.project_id, Project.status == "active")
                        .with_for_update(key_share=True)
                    )
                    current = await session.scalar(
                        select(model)
                        .where(
                            model.id == generation.id,
                            model.project_id == generation.project_id,
                            model.status == "active",
                        )
                        .with_for_update()
                    )
                    if active is None or current is None:
                        continue
                    if not knowledge:
                        settings = await session.scalar(
                            select(CatalogSettings).where(
                                CatalogSettings.project_id == generation.project_id
                            )
                        )
                        if (
                            settings is None
                            or settings.catalog_revision != generation.target_revision
                        ):
                            status, error = "unknown", "catalog_revision_pending"
                    current.search_checked_at = now
                    current.search_integrity_status, current.search_integrity_error = status, error
                    checked += 1
                if status in {"mismatch", "unavailable"}:
                    logger.warning(
                        "Search generation integrity requires attention",
                        extra={
                            "project_id": generation.project_id,
                            "generation_id": generation.id,
                            "domain": "knowledge" if knowledge else "catalog",
                            "error_code": error,
                        },
                    )
    return checked
