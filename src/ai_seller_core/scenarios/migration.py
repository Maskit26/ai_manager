from __future__ import annotations

import hashlib
import json
from collections.abc import Callable
from copy import deepcopy
from typing import Any

from ai_seller_core.scenarios.config import (
    ScenarioGraphValidationError,
    validate_scenario_graph,
)

CURRENT_SCENARIO_GRAPH_VERSION = 2


class ScenarioGraphMigrationError(ValueError):
    pass


Migrator = Callable[[dict[str, Any]], dict[str, Any]]


def _migrate_v1_to_v2(graph: dict[str, Any]) -> dict[str, Any]:
    migrated = deepcopy(graph)
    migrated["schema_version"] = 2
    return migrated


MIGRATORS: dict[tuple[int, int], Migrator] = {
    (1, 2): _migrate_v1_to_v2,
}


def migrate_scenario_graph(
    value: object,
    *,
    target_version: int = CURRENT_SCENARIO_GRAPH_VERSION,
) -> tuple[dict[str, Any], tuple[str, ...]]:
    if not isinstance(value, dict):
        raise ScenarioGraphMigrationError("scenario_graph must be an object")

    validated = validate_scenario_graph(value)
    current_version = validated.schema_version
    if target_version < current_version:
        raise ScenarioGraphMigrationError(
            f"Cannot migrate scenario_graph v{current_version} down to v{target_version}"
        )

    current = validated.model_dump(mode="json")
    migration_chain: list[str] = []
    while current_version < target_version:
        next_version = current_version + 1
        migrator = MIGRATORS.get((current_version, next_version))
        if migrator is None:
            raise ScenarioGraphMigrationError(
                f"No scenario_graph migrator is registered for v{current_version}->v{next_version}"
            )
        try:
            current = migrator(current)
            validate_scenario_graph(current)
        except (ScenarioGraphMigrationError, ScenarioGraphValidationError) as exc:
            raise ScenarioGraphMigrationError(
                f"scenario_graph migration v{current_version}->v{next_version} failed: {exc}"
            ) from exc
        migration_chain.append(f"v{current_version}->v{next_version}")
        current_version = next_version

    return current, tuple(migration_chain)


def migrate_agent_snapshot(
    snapshot: dict[str, Any],
    *,
    target_version: int = CURRENT_SCENARIO_GRAPH_VERSION,
) -> tuple[dict[str, Any], tuple[str, ...]]:
    migrated = deepcopy(snapshot)
    graph = migrated.get("scenario_graph")
    if graph is None:
        raise ScenarioGraphMigrationError("Agent snapshot has no scenario_graph")
    migrated_graph, migration_chain = migrate_scenario_graph(
        graph,
        target_version=target_version,
    )
    migrated["scenario_graph"] = migrated_graph
    return migrated, migration_chain


def canonical_json_hash(value: object) -> str:
    encoded = json.dumps(
        value,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
    ).encode("utf-8")
    return hashlib.sha256(encoded).hexdigest()
