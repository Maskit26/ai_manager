from __future__ import annotations

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.persistence.access_policy import Principal, ProjectPermission
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.billing_models import LlmModel
from ai_seller_core.persistence.catalog_models import (
    KnowledgeGeneration,
    ProjectKnowledgeSettings,
)
from ai_seller_core.persistence.dialog_settings_service import (
    DialogSettingsRevisionConflictError,
)
from ai_seller_core.persistence.models import AuditLog, Project


class EmbeddingModelUnavailableError(ValueError):
    def __init__(self, model_id: str) -> None:
        super().__init__(
            f"Embedding model {model_id!r} is not active or lacks embeddings capability"
        )
        self.model_id = model_id


class KnowledgeDocumentsRequiredError(ValueError):
    pass


def _require_transaction(session: AsyncSession) -> None:
    if not session.in_transaction():
        raise RuntimeError("Knowledge settings operations require an active transaction")


async def get_active_knowledge_settings(
    session: AsyncSession,
    *,
    project_id: str,
) -> ProjectKnowledgeSettings | None:
    _require_transaction(session)
    return await session.scalar(
        select(ProjectKnowledgeSettings)
        .where(ProjectKnowledgeSettings.project_id == project_id)
        .order_by(ProjectKnowledgeSettings.revision.desc())
        .limit(1)
    )


async def get_active_knowledge_generation(
    session: AsyncSession,
    *,
    project_id: str,
    generation_id: str | None,
) -> KnowledgeGeneration | None:
    _require_transaction(session)
    if generation_id is None:
        return None
    return await session.scalar(
        select(KnowledgeGeneration).where(
            KnowledgeGeneration.project_id == project_id,
            KnowledgeGeneration.id == generation_id,
        )
    )


async def update_knowledge_settings(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    expected_revision: int,
    embedding_model_id: str | None,
    embedding_model_version: int | None,
    initialize_default: bool = False,
) -> ProjectKnowledgeSettings | None:
    _require_transaction(session)
    project = await require_project_access(
        session,
        principal,
        project_id,
        permission=ProjectPermission.MANAGE,
    )
    await session.scalar(select(Project.id).where(Project.id == project.id).with_for_update())

    current = await get_active_knowledge_settings(session, project_id=project_id)
    current_revision = current.revision if current is not None else 0
    if current_revision != expected_revision:
        raise DialogSettingsRevisionConflictError(current_revision)

    if initialize_default:
        return await ensure_embedding_settings(
            session, project_id=project_id, actor_id=principal.user_id
        )
    if (embedding_model_id is None) != (embedding_model_version is None):
        raise ValueError(
            "embedding_model_id and embedding_model_version must be set or cleared together"
        )
    if embedding_model_id is not None:
        await require_embedding_model(session, embedding_model_id, embedding_model_version)

    if (
        current is not None
        and current.embedding_model_id == embedding_model_id
        and current.embedding_model_version == embedding_model_version
    ):
        return current

    revision = current_revision + 1
    record = ProjectKnowledgeSettings(
        project_id=project_id,
        revision=revision,
        embedding_model_id=embedding_model_id,
        embedding_model_version=embedding_model_version,
        active_generation_id=(current.active_generation_id if current is not None else None),
        **({name: getattr(current, name) for name in (
            "rag_mode", "search_type", "relevance_threshold", "max_chunks",
            "max_chunk_chars", "token_budget",
        )} if current is not None else {}),
        created_by=principal.user_id,
    )
    session.add(record)
    session.add(
        AuditLog(
            account_id=project.account_id,
            project_id=project_id,
            actor_id=principal.user_id,
            action="project.knowledge_settings.updated",
            entity_type="project_knowledge_settings",
            entity_id=project_id,
            diff={"revision": str(revision)},
        )
    )
    await session.flush()
    return record


async def require_embedding_model(session, model_id, model_version):
    if not isinstance(model_version, int) or isinstance(model_version, bool) or model_version < 1:
        raise EmbeddingModelUnavailableError(model_id)
    model = await session.scalar(
        select(LlmModel)
        .where(
            LlmModel.model_id == model_id,
            LlmModel.version == model_version,
            LlmModel.is_active.is_(True),
        )
        .with_for_update(read=True)
    )
    if model is None or model.capabilities.get("embeddings") is not True:
        raise EmbeddingModelUnavailableError(model_id)
    return model


async def ensure_embedding_settings(session, *, project_id, actor_id=None):
    """Persist a default once, in the caller's write transaction; never used by GET."""
    _require_transaction(session)
    project = await session.scalar(
        select(Project).where(Project.id == project_id).with_for_update(key_share=True)
    )
    if project is None:
        raise LookupError("Project not found")
    current = await get_active_knowledge_settings(session, project_id=project_id)
    if current is not None:
        return current
    model = await session.scalar(
        select(LlmModel)
        .where(LlmModel.is_active.is_(True), LlmModel.capabilities.contains({"embeddings": True}))
        .order_by(LlmModel.model_id, LlmModel.version)
        .limit(1)
        .with_for_update(read=True)
    )
    record = ProjectKnowledgeSettings(
        project_id=project_id,
        revision=1,
        embedding_model_id=model.model_id if model else None,
        embedding_model_version=model.version if model else None,
        created_by=actor_id,
    )
    session.add(record)
    session.add(
        AuditLog(
            account_id=project.account_id,
            project_id=project_id,
            actor_id=actor_id,
            action="project.knowledge_settings.updated",
            entity_type="project_knowledge_settings",
            entity_id=project_id,
            diff={"revision": "1"},
        )
    )
    await session.flush()
    return record


async def embedding_domain_state(session, *, project_id, record):
    from ai_seller_core.persistence.catalog_pipeline_models import (
        CatalogGeneration,
        CatalogSettings,
    )

    settings = await session.scalar(
        select(CatalogSettings).where(CatalogSettings.project_id == project_id)
    )
    catalog = None
    if settings and settings.active_generation_id:
        catalog = await session.scalar(
            select(CatalogGeneration).where(
                CatalogGeneration.project_id == project_id,
                CatalogGeneration.id == settings.active_generation_id,
            )
        )
    selected = (
        (record.embedding_model_id, record.embedding_model_version) if record else (None, None)
    )
    knowledge = await get_active_knowledge_generation(
        session,
        project_id=project_id,
        generation_id=record.active_generation_id if record else None,
    )
    available = False
    if selected[0] is not None:
        model = await session.scalar(
            select(LlmModel).where(
                LlmModel.model_id == selected[0],
                LlmModel.version == selected[1],
                LlmModel.is_active.is_(True),
            )
        )
        available = model is not None and model.capabilities.get("embeddings") is True

    def requires(generation):
        return selected[0] is not None and (
            generation is None
            or generation.status != "active"
            or (generation.model_id, generation.model_version) != selected
        )

    return {
        "selected_model_available": available,
        "catalog_active_generation": catalog,
        "catalog_reindex_required": requires(catalog),
        "knowledge_reindex_required": requires(knowledge),
    }


async def estimate_embedding_rebuild(session, *, project_id, expected_revision, domains):
    """Read-only upper reserve bound from the active tariff; never reserves or calls an LLM."""
    from decimal import ROUND_CEILING, Decimal

    from sqlalchemy import func

    from ai_seller_core.persistence.catalog_models import CatalogSource, KbDocument, Product
    from ai_seller_core.persistence.knowledge_chunking import split_knowledge_text
    from ai_seller_core.persistence.usage_service import calculate_llm_cost

    current = await get_active_knowledge_settings(session, project_id=project_id)
    revision = current.revision if current else 0
    if revision != expected_revision:
        raise DialogSettingsRevisionConflictError(revision)
    if current is None or current.embedding_model_id is None:
        raise EmbeddingModelUnavailableError("not_selected")
    await require_embedding_model(
        session, current.embedding_model_id, current.embedding_model_version
    )
    prices = (
        await session.scalars(
            select(LlmModel).where(
                LlmModel.model_id == current.embedding_model_id, LlmModel.is_active.is_(True)
            )
        )
    ).all()
    if len(prices) != 1:
        raise ValueError("Active embedding price is ambiguous or unavailable")
    price = prices[0]
    window = price.capabilities.get("context_window_tokens")
    if not isinstance(window, int) or isinstance(window, bool) or window <= 0:
        raise ValueError("Embedding context_window_tokens must be configured")
    # Any batch of 1..32 items is covered, including per-call rounding/tier changes.
    per_item_bound = max(
        calculate_llm_cost(price, input_tokens=window * n, output_tokens=0) / Decimal(n)
        for n in range(1, 33)
    )
    results = []
    for domain in domains:
        if domain == "catalog":
            count = await session.scalar(
                select(func.count())
                .select_from(Product)
                .join(
                    CatalogSource,
                    (CatalogSource.project_id == Product.project_id)
                    & (CatalogSource.id == Product.source_id),
                )
                .where(
                    Product.project_id == project_id,
                    Product.status == "active",
                    CatalogSource.is_authoritative.is_(True),
                    CatalogSource.status == "active",
                )
            )
        else:
            count = 0
            result = await session.stream_scalars(
                select(KbDocument.content)
                .where(
                    KbDocument.project_id == project_id,
                    KbDocument.status == "active",
                    KbDocument.content.is_not(None),
                )
                .execution_options(yield_per=100)
            )
            async for content in result:
                count += len(split_knowledge_text(content))
        results.append(
            {
                "domain": domain,
                "items": count,
                "maximum_input_tokens": window * count,
                "maximum_cost": str(
                    (per_item_bound * count).quantize(Decimal("0.01"), rounding=ROUND_CEILING)
                ),
            }
        )
    return {
        "revision": revision,
        "model_id": current.embedding_model_id,
        "model_version": current.embedding_model_version,
        "price_version": price.version,
        "estimate_kind": "context_window_reserve_upper_bound",
        "price_is_fixed": False,
        "items": results,
    }
