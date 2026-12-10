from __future__ import annotations

from copy import deepcopy
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.persistence.models import (
    AgentRelease,
    AgentReleaseRuntimeProjection,
)
from ai_seller_core.scenarios.migration import (
    CURRENT_SCENARIO_GRAPH_VERSION,
    ScenarioGraphMigrationError,
    canonical_json_hash,
    migrate_agent_snapshot,
)


class AgentReleaseProjectionError(RuntimeError):
    pass


async def prepare_release_runtime_projection(
    db: AsyncSession,
    release: AgentRelease,
) -> AgentReleaseRuntimeProjection:
    if not db.in_transaction():
        raise RuntimeError("prepare_release_runtime_projection requires an active transaction")

    source_release = await db.scalar(
        select(AgentRelease.id)
        .where(
            AgentRelease.id == release.id,
            AgentRelease.project_id == release.project_id,
        )
        .with_for_update()
    )
    if source_release is None:
        raise AgentReleaseProjectionError(f"Agent release {release.id!r} no longer exists")

    source_hash = canonical_json_hash(release.snapshot)
    projection = await db.scalar(
        select(AgentReleaseRuntimeProjection)
        .where(
            AgentReleaseRuntimeProjection.release_id == release.id,
            AgentReleaseRuntimeProjection.target_schema_version == CURRENT_SCENARIO_GRAPH_VERSION,
        )
        .with_for_update()
    )
    if projection is not None:
        if projection.source_snapshot_hash != source_hash:
            raise AgentReleaseProjectionError(
                "Runtime projection source hash does not match the immutable release snapshot"
            )
        if projection.status == "valid" and projection.projection is not None:
            return projection

    try:
        migrated_snapshot, migration_chain = migrate_agent_snapshot(release.snapshot)
    except ScenarioGraphMigrationError as exc:
        raise AgentReleaseProjectionError(str(exc)) from exc

    model_price_versions = release.snapshot.get("model_price_versions")
    if isinstance(model_price_versions, dict):
        migrated_snapshot["model_price_versions"] = dict(model_price_versions)

    if projection is None:
        projection = AgentReleaseRuntimeProjection(
            release_id=release.id,
            project_id=release.project_id,
            agent_id=release.agent_id,
            target_schema_version=CURRENT_SCENARIO_GRAPH_VERSION,
            source_snapshot_hash=source_hash,
            projection=migrated_snapshot,
            migration_chain=list(migration_chain),
            status="valid",
        )
        db.add(projection)
    else:
        projection.projection = migrated_snapshot
        projection.migration_chain = list(migration_chain)
        projection.status = "valid"
        projection.diagnostic_code = None
        projection.diagnostic_message = None
    await db.flush()
    return projection


async def get_verified_release_runtime_snapshot(
    db: AsyncSession,
    release: AgentRelease,
) -> dict[str, Any]:
    projection = await prepare_release_runtime_projection(db, release)
    if projection.projection is None:
        raise AgentReleaseProjectionError(
            f"Runtime projection for release {release.id!r} has no payload"
        )
    return deepcopy(projection.projection)
