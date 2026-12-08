from collections.abc import Mapping
from copy import deepcopy
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

from sqlalchemy import and_, exists, func, or_, select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.persistence.access_policy import (
    AuthorizationError,
    PlatformPrincipal,
    Principal,
    ProjectPermission,
    require_scopes,
)
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.models import (
    AgentDraft,
    ScenarioTemplate,
    ScenarioTemplateInstallation,
    ScenarioTemplateVersion,
)
from ai_seller_core.scenarios.config import validate_scenario_graph
from ai_seller_core.scenarios.migration import migrate_scenario_graph

_PLATFORM_TEMPLATE_WRITE = "platform:scenario_templates:write"
_PROJECT_TEMPLATE_READ = ("agents:read",)
_PROJECT_TEMPLATE_WRITE = ("agents:write",)


def _require_transaction(session: AsyncSession) -> None:
    if not session.in_transaction():
        raise RuntimeError("Scenario template writes require an active transaction")


def _require_platform_template_write(principal: PlatformPrincipal) -> None:
    if _PLATFORM_TEMPLATE_WRITE not in principal.scopes:
        raise AuthorizationError("Required platform access scope is missing")


def _validate_template_metadata(name: str) -> str:
    normalized = name.strip()
    if not normalized:
        raise ValueError("Template name must not be empty")
    if len(normalized) > 200:
        raise ValueError("Template name must be at most 200 characters")
    return normalized


def _validate_kind(kind: str) -> None:
    if kind not in {"single", "bundle"}:
        raise ValueError("Template kind must be 'single' or 'bundle'")


def _normalized_graph(value: object) -> dict[str, Any]:
    migrated, _ = migrate_scenario_graph(value)
    return validate_scenario_graph(migrated).model_dump(mode="json")


async def _get_template_version(
    session: AsyncSession,
    *,
    template_id: str,
    version: int,
    lock: bool = False,
) -> ScenarioTemplateVersion | None:
    statement = select(ScenarioTemplateVersion).where(
        ScenarioTemplateVersion.template_id == template_id,
        ScenarioTemplateVersion.version == version,
    )
    if lock:
        statement = statement.with_for_update()
    return await session.scalar(statement)


async def _get_project_template(
    session: AsyncSession,
    *,
    project_id: str,
    template_id: str,
    lock: bool = False,
) -> ScenarioTemplate | None:
    statement = select(ScenarioTemplate).where(
        ScenarioTemplate.id == template_id,
        ScenarioTemplate.scope == "project",
        ScenarioTemplate.project_id == project_id,
    )
    if lock:
        statement = statement.with_for_update()
    return await session.scalar(statement)


async def _get_platform_template(
    session: AsyncSession,
    *,
    template_id: str,
    lock: bool = False,
) -> ScenarioTemplate | None:
    statement = select(ScenarioTemplate).where(
        ScenarioTemplate.id == template_id,
        ScenarioTemplate.scope == "platform",
    )
    if lock:
        statement = statement.with_for_update()
    return await session.scalar(statement)


async def _create_version(
    session: AsyncSession,
    template: ScenarioTemplate,
    *,
    scenario_graph: object,
    kind: str,
) -> ScenarioTemplateVersion:
    _validate_kind(kind)
    graph = _normalized_graph(scenario_graph)
    next_version = await session.scalar(
        select(func.coalesce(func.max(ScenarioTemplateVersion.version), 0) + 1).where(
            ScenarioTemplateVersion.template_id == template.id
        )
    )
    version = ScenarioTemplateVersion(
        template_id=template.id,
        version=next_version or 1,
        scenario_graph=graph,
        kind=kind,
        status="draft",
    )
    session.add(version)
    await session.flush()
    return version


async def _publish_version(
    session: AsyncSession,
    *,
    template_id: str,
    version_number: int,
) -> ScenarioTemplateVersion:
    version = await _get_template_version(
        session,
        template_id=template_id,
        version=version_number,
        lock=True,
    )
    if version is None:
        raise LookupError("Scenario template version not found")
    if version.status == "published":
        return version
    if version.status != "draft":
        raise ValueError("Only draft template versions can be published")
    version.status = "published"
    version.published_at = datetime.now(UTC)
    await session.flush()
    return version


async def create_platform_template(
    session: AsyncSession,
    *,
    principal: PlatformPrincipal,
    name: str,
    description: str | None = None,
) -> ScenarioTemplate:
    _require_transaction(session)
    _require_platform_template_write(principal)
    template = ScenarioTemplate(
        scope="platform",
        project_id=None,
        name=_validate_template_metadata(name),
        description=description,
    )
    session.add(template)
    await session.flush()
    return template


async def update_platform_template(
    session: AsyncSession,
    *,
    principal: PlatformPrincipal,
    template_id: str,
    changes: Mapping[str, object],
) -> ScenarioTemplate:
    _require_transaction(session)
    _require_platform_template_write(principal)
    if not changes or not set(changes).issubset({"name", "description"}):
        raise ValueError("Template updates must contain name and/or description")
    template = await _get_platform_template(session, template_id=template_id, lock=True)
    if template is None:
        raise LookupError("Scenario template not found")
    if "name" in changes:
        value = changes["name"]
        if not isinstance(value, str):
            raise ValueError("Template name must be a string")
        template.name = _validate_template_metadata(value)
    if "description" in changes:
        value = changes["description"]
        if value is not None and not isinstance(value, str):
            raise ValueError("Template description must be a string or null")
        template.description = value
    await session.flush()
    return template


async def create_platform_template_version(
    session: AsyncSession,
    *,
    principal: PlatformPrincipal,
    template_id: str,
    scenario_graph: object,
    kind: str,
) -> ScenarioTemplateVersion:
    _require_transaction(session)
    _require_platform_template_write(principal)
    template = await _get_platform_template(session, template_id=template_id, lock=True)
    if template is None:
        raise LookupError("Scenario template not found")
    return await _create_version(
        session,
        template,
        scenario_graph=scenario_graph,
        kind=kind,
    )


async def publish_platform_template_version(
    session: AsyncSession,
    *,
    principal: PlatformPrincipal,
    template_id: str,
    version: int,
) -> ScenarioTemplateVersion:
    _require_transaction(session)
    _require_platform_template_write(principal)
    if await _get_platform_template(session, template_id=template_id, lock=True) is None:
        raise LookupError("Scenario template not found")
    return await _publish_version(
        session,
        template_id=template_id,
        version_number=version,
    )


async def list_platform_templates(
    session: AsyncSession,
    *,
    principal: Principal,
) -> list[ScenarioTemplate]:
    require_scopes(principal, ("agents:read",))
    has_published_version = exists(
        select(ScenarioTemplateVersion.id).where(
            ScenarioTemplateVersion.template_id == ScenarioTemplate.id,
            ScenarioTemplateVersion.status == "published",
        )
    )
    result = await session.scalars(
        select(ScenarioTemplate)
        .where(
            ScenarioTemplate.scope == "platform",
            has_published_version,
        )
        .order_by(ScenarioTemplate.name, ScenarioTemplate.id)
    )
    return list(result.all())


async def get_platform_template(
    session: AsyncSession,
    *,
    principal: Principal,
    template_id: str,
) -> tuple[ScenarioTemplate, list[ScenarioTemplateVersion]]:
    require_scopes(principal, ("agents:read",))
    template = await _get_platform_template(session, template_id=template_id)
    if template is None:
        raise LookupError("Scenario template not found")
    versions = list(
        (
            await session.scalars(
                select(ScenarioTemplateVersion)
                .where(
                    ScenarioTemplateVersion.template_id == template_id,
                    ScenarioTemplateVersion.status == "published",
                )
                .order_by(ScenarioTemplateVersion.version)
            )
        ).all()
    )
    if not versions:
        raise LookupError("Scenario template not found")
    return template, versions


async def create_project_template(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    name: str,
    description: str | None = None,
) -> ScenarioTemplate:
    _require_transaction(session)
    await require_project_access(
        session,
        principal,
        project_id,
        permission=ProjectPermission.MANAGE,
        required_scopes=_PROJECT_TEMPLATE_WRITE,
    )
    template = ScenarioTemplate(
        scope="project",
        project_id=project_id,
        name=_validate_template_metadata(name),
        description=description,
    )
    session.add(template)
    await session.flush()
    return template


async def update_project_template(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    template_id: str,
    changes: Mapping[str, object],
) -> ScenarioTemplate:
    _require_transaction(session)
    await require_project_access(
        session,
        principal,
        project_id,
        permission=ProjectPermission.MANAGE,
        required_scopes=_PROJECT_TEMPLATE_WRITE,
    )
    if not changes or not set(changes).issubset({"name", "description"}):
        raise ValueError("Template updates must contain name and/or description")
    template = await _get_project_template(
        session,
        project_id=project_id,
        template_id=template_id,
        lock=True,
    )
    if template is None:
        raise LookupError("Scenario template not found")
    if "name" in changes:
        value = changes["name"]
        if not isinstance(value, str):
            raise ValueError("Template name must be a string")
        template.name = _validate_template_metadata(value)
    if "description" in changes:
        value = changes["description"]
        if value is not None and not isinstance(value, str):
            raise ValueError("Template description must be a string or null")
        template.description = value
    await session.flush()
    await session.refresh(template)
    return template


async def create_project_template_version(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    template_id: str,
    scenario_graph: object,
    kind: str,
) -> ScenarioTemplateVersion:
    _require_transaction(session)
    await require_project_access(
        session,
        principal,
        project_id,
        permission=ProjectPermission.MANAGE,
        required_scopes=_PROJECT_TEMPLATE_WRITE,
    )
    template = await _get_project_template(
        session,
        project_id=project_id,
        template_id=template_id,
        lock=True,
    )
    if template is None:
        raise LookupError("Scenario template not found")
    return await _create_version(
        session,
        template,
        scenario_graph=scenario_graph,
        kind=kind,
    )


async def publish_project_template_version(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    template_id: str,
    version: int,
) -> ScenarioTemplateVersion:
    _require_transaction(session)
    await require_project_access(
        session,
        principal,
        project_id,
        permission=ProjectPermission.MANAGE,
        required_scopes=_PROJECT_TEMPLATE_WRITE,
    )
    if (
        await _get_project_template(
            session,
            project_id=project_id,
            template_id=template_id,
            lock=True,
        )
        is None
    ):
        raise LookupError("Scenario template not found")
    return await _publish_version(
        session,
        template_id=template_id,
        version_number=version,
    )


async def list_project_templates(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
) -> list[ScenarioTemplate]:
    await require_project_access(
        session,
        principal,
        project_id,
        permission=ProjectPermission.READ,
        required_scopes=_PROJECT_TEMPLATE_READ,
    )
    result = await session.scalars(
        select(ScenarioTemplate)
        .where(
            ScenarioTemplate.scope == "project",
            ScenarioTemplate.project_id == project_id,
        )
        .order_by(ScenarioTemplate.name, ScenarioTemplate.id)
    )
    return list(result.all())


async def get_project_template(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    template_id: str,
) -> tuple[ScenarioTemplate, list[ScenarioTemplateVersion]]:
    await require_project_access(
        session,
        principal,
        project_id,
        permission=ProjectPermission.READ,
        required_scopes=_PROJECT_TEMPLATE_READ,
    )
    template = await _get_project_template(
        session,
        project_id=project_id,
        template_id=template_id,
    )
    if template is None:
        raise LookupError("Scenario template not found")
    versions = list(
        (
            await session.scalars(
                select(ScenarioTemplateVersion)
                .where(ScenarioTemplateVersion.template_id == template_id)
                .order_by(ScenarioTemplateVersion.version)
            )
        ).all()
    )
    return template, versions


def _copy_graph_ids(graph: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    copied = deepcopy(graph)
    group_id_map = {group["id"]: str(uuid4()) for group in copied.get("groups", [])}
    for group in copied.get("groups", []):
        group["id"] = group_id_map[group["id"]]

    copied_scenario_ids: list[str] = []
    for scenario in copied.get("scenarios", []):
        node_id_map = {node["id"]: str(uuid4()) for node in scenario.get("nodes", [])}
        new_scenario_id = str(uuid4())
        copied_scenario_ids.append(new_scenario_id)
        scenario["id"] = new_scenario_id
        if scenario.get("group_id") is not None:
            scenario["group_id"] = group_id_map[scenario["group_id"]]
        if scenario.get("entry_node_id") is not None:
            scenario["entry_node_id"] = node_id_map[scenario["entry_node_id"]]
        for node in scenario.get("nodes", []):
            node["id"] = node_id_map[node["id"]]
        for edge in scenario.get("edges", []):
            edge["source"] = node_id_map[edge["source"]]
            edge["target"] = node_id_map[edge["target"]]
    return copied, copied_scenario_ids


async def install_scenario_template(
    session: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    agent_id: str,
    template_id: str,
    version: int,
) -> ScenarioTemplateInstallation:
    _require_transaction(session)
    await require_project_access(
        session,
        principal,
        project_id,
        permission=ProjectPermission.MANAGE,
        required_scopes=_PROJECT_TEMPLATE_WRITE,
    )
    template = await session.scalar(
        select(ScenarioTemplate).where(
            ScenarioTemplate.id == template_id,
            or_(
                ScenarioTemplate.scope == "platform",
                and_(
                    ScenarioTemplate.scope == "project",
                    ScenarioTemplate.project_id == project_id,
                ),
            ),
        )
    )
    if template is None:
        raise LookupError("Scenario template not found")
    template_version = await _get_template_version(
        session,
        template_id=template_id,
        version=version,
        lock=True,
    )
    if template_version is None or template_version.status != "published":
        raise LookupError("Published scenario template version not found")

    draft = await session.scalar(
        select(AgentDraft)
        .where(
            AgentDraft.project_id == project_id,
            AgentDraft.agent_id == agent_id,
        )
        .with_for_update()
    )
    if draft is None:
        raise LookupError("Agent draft not found")

    source_graph = _normalized_graph(template_version.scenario_graph)
    current_graph = draft.config.get("scenario_graph")
    if current_graph is None:
        target_graph: dict[str, Any] = {
            "schema_version": source_graph["schema_version"],
            "groups": [],
            "scenarios": [],
        }
    else:
        target_graph = _normalized_graph(current_graph)
    copied_graph, copied_scenario_ids = _copy_graph_ids(source_graph)
    merged_graph = {
        **target_graph,
        "groups": [*target_graph["groups"], *copied_graph["groups"]],
        "scenarios": [*target_graph["scenarios"], *copied_graph["scenarios"]],
    }
    merged_graph = _normalized_graph(merged_graph)
    draft.config = {**deepcopy(draft.config), "scenario_graph": merged_graph}

    installation = ScenarioTemplateInstallation(
        project_id=project_id,
        agent_id=agent_id,
        source_template_id=template_id,
        source_version=version,
        copied_scenario_ids=copied_scenario_ids,
    )
    session.add(installation)
    await session.flush()
    return installation
