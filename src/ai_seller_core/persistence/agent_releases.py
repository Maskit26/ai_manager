from copy import deepcopy
from typing import Any

from pydantic import TypeAdapter, ValidationError
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.core.validation import ValidationIssue, format_field_path
from ai_seller_core.dialog.model_contract import AgentModelSettings
from ai_seller_core.persistence.access_policy import Principal, ProjectPermission
from ai_seller_core.persistence.agent_release_projection_service import (
    get_verified_release_runtime_snapshot,
)
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.entitlements_service import check_access
from ai_seller_core.persistence.knowledge_settings_service import (
    get_active_knowledge_settings,
)
from ai_seller_core.persistence.models import (
    Agent,
    AgentDraft,
    AgentRelease,
    DialogSession,
    LlmModel,
    Project,
)
from ai_seller_core.scenarios.config import (
    LlmNode,
    ResponseSettings,
    ScenarioGraph,
    ScenarioGraphValidationError,
    SkillDefinition,
    validate_scenario_graph,
)
from ai_seller_core.scenarios.cursor import is_resumable_llm_cursor
from ai_seller_core.scenarios.migration import (
    ScenarioGraphMigrationError,
    migrate_scenario_graph,
)


class AgentConfigValidationError(ValueError):
    """Raised when an agent config violates the persistence contract."""

    def __init__(
        self,
        message: str,
        details: list[ValidationIssue] | None = None,
    ) -> None:
        super().__init__(message)
        self.details = details or []


class AgentDraftPreconditionError(ValueError):
    """Raised when an agent draft update has a missing or invalid If-Match header."""


class AgentDraftRevisionConflictError(Exception):
    """Raised when an agent draft changed after the client read it."""

    def __init__(self, current_revision: int) -> None:
        super().__init__("Agent draft revision does not match the current revision")
        self.current_revision = current_revision


class AgentAlreadyExistsError(Exception):
    """Raised when a project already has its single supported agent."""


RELEASE_CONFIG_KEYS = frozenset(
    {
        "prompt",
        "tone",
        "model_settings",
        "sales_rules",
        "functions",
        "response_settings",
        "scenario_graph",
        "skills",
    }
)
OPTIONAL_RELEASE_CONFIG_KEYS = frozenset({"skills"})
EXCLUDED_CONFIG_KEYS = frozenset(
    {
        "api_key",
        "access_token",
        "catalog",
        "catalog_id",
        "channel_credentials",
        "client_secret",
        "credential",
        "credentials",
        "api_credentials",
        "authorization",
        "kb",
        "kb_id",
        "knowledge_base",
        "knowledge_base_id",
        "knowledgebase",
        "password",
        "private_key",
        "product_catalog",
        "refresh_token",
        "secret",
        "secrets",
        "token",
        "oauth_token",
    }
)


def _require_transaction(db: AsyncSession) -> None:
    if not db.in_transaction():
        raise RuntimeError("Agent release operations require an active transaction")


def _canonicalize_config(config: dict[str, Any]) -> dict[str, Any]:
    canonical = deepcopy(config)
    graph = canonical.get("scenario_graph")
    if graph is None:
        return canonical
    try:
        canonical_graph, _ = migrate_scenario_graph(graph)
    except ScenarioGraphMigrationError as exc:
        raise AgentConfigValidationError(str(exc)) from exc
    canonical["scenario_graph"] = canonical_graph
    return canonical


def _configured_model_ids(config: dict[str, Any]) -> set[str]:
    model_ids: set[str] = set()
    model_settings = config.get("model_settings")
    default_model_id = (
        model_settings.get("model_id")
        if isinstance(model_settings, dict)
        else None
    )
    if isinstance(default_model_id, str) and default_model_id:
        model_ids.add(default_model_id)

    scenario_graph = config.get("scenario_graph")
    scenarios = scenario_graph.get("scenarios") if isinstance(scenario_graph, dict) else None
    if not isinstance(scenarios, list):
        return model_ids
    for scenario in scenarios:
        nodes = scenario.get("nodes") if isinstance(scenario, dict) else None
        if not isinstance(nodes, list):
            continue
        for node in nodes:
            if not isinstance(node, dict) or node.get("type") != "llm":
                continue
            model_id = node.get("model_id") or default_model_id
            if isinstance(model_id, str) and model_id:
                model_ids.add(model_id)
    return model_ids


def _has_semantic_conditions(config: dict[str, Any]) -> bool:
    scenario_graph = config.get("scenario_graph")
    scenarios = scenario_graph.get("scenarios") if isinstance(scenario_graph, dict) else None
    if not isinstance(scenarios, list):
        return False
    for scenario in scenarios:
        nodes = scenario.get("nodes") if isinstance(scenario, dict) else None
        if not isinstance(nodes, list):
            continue
        for node in nodes:
            conditions = node.get("conditions") if isinstance(node, dict) else None
            if not isinstance(conditions, list):
                continue
            if any(
                isinstance(condition, dict)
                and condition.get("match_type") == "semantic"
                for condition in conditions
            ):
                return True
    return False


async def _pin_model_price_versions(
    db: AsyncSession,
    model_ids: set[str],
    *,
    embedding_model_id: str | None = None,
) -> dict[str, int]:
    if not model_ids and embedding_model_id is None:
        return {}
    active_models = list(
        (
            await db.scalars(
                select(LlmModel)
                .where(LlmModel.is_active.is_(True))
                .with_for_update()
            )
        ).all()
    )
    if embedding_model_id is not None:
        embedding_models = [
            model for model in active_models if model.model_id == embedding_model_id
        ]
        if len(embedding_models) != 1:
            raise AgentConfigValidationError(
                "A release with semantic conditions requires an active price "
                f"version for embedding model {embedding_model_id!r}"
            )
        embedding_model = embedding_models[0]
        embedding_capability = embedding_model.capabilities.get("embeddings")
        if embedding_capability is False:
            raise AgentConfigValidationError(
                f"Embedding model {embedding_model.model_id!r} explicitly does not "
                "support embeddings"
            )
        if embedding_capability is not True:
            raise AgentConfigValidationError(
                f"Embedding model {embedding_model.model_id!r} does not explicitly "
                "support embeddings"
            )
        context_window = embedding_model.capabilities.get("context_window_tokens")
        if (
            not isinstance(context_window, int)
            or isinstance(context_window, bool)
            or context_window <= 0
        ):
            raise AgentConfigValidationError(
                f"Embedding model {embedding_model.model_id!r} must configure "
                "a positive context_window_tokens"
            )
        model_ids.add(embedding_model.model_id)
    if not model_ids:
        return {}
    versions: dict[str, int] = {}
    for model in active_models:
        if model.model_id not in model_ids:
            continue
        if model.model_id in versions:
            raise AgentConfigValidationError(
                f"More than one active price version exists for model {model.model_id!r}"
            )
        versions[model.model_id] = model.version
    missing = model_ids - versions.keys()
    if missing:
        raise AgentConfigValidationError(
            "An active price version is required for every model in a published release: "
            + ", ".join(sorted(missing))
        )
    return versions


async def validate_agent_draft_config(
    db: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    config: dict[str, Any],
) -> list[dict[str, str | None]]:
    _require_transaction(db)
    await _require_configuration_access(db, principal=principal, project_id=project_id)
    _validate_config(config)
    return await _agent_model_compatibility_warnings(db, config)


async def _agent_model_compatibility_warnings(
    db: AsyncSession,
    config: dict[str, Any],
    *,
    embedding_model_id: str | None = None,
) -> list[dict[str, str | None]]:
    model_settings = config.get("model_settings")
    if not isinstance(model_settings, dict):
        model_settings = {}

    requirements: set[tuple[str, str | None, str]] = set()
    selected_models: set[tuple[str, str | None]] = set()
    warnings: list[dict[str, str | None]] = []
    if model_settings.get("temperature") is not None:
        requirements.update(
            (model_id, None, "temperature") for model_id in _configured_model_ids(config)
        )

    default_model_id = model_settings.get("model_id")
    scenario_graph = config.get("scenario_graph")
    scenarios = scenario_graph.get("scenarios", []) if isinstance(scenario_graph, dict) else []
    for scenario in scenarios:
        if not isinstance(scenario, dict):
            continue
        for node in scenario.get("nodes", []):
            if not isinstance(node, dict) or node.get("type") != "llm":
                continue
            node_id = node.get("id")
            node_id = node_id if isinstance(node_id, str) else None
            model_id = node.get("model_id") or default_model_id
            if not isinstance(model_id, str) or not model_id.strip():
                warnings.append(
                    {
                        "model_id": None,
                        "node_id": node_id,
                        "setting": "model_id",
                        "status": "unverified",
                        "message": (
                            "No model_id is configured on this LLM node or inherited "
                            "from the Agent."
                        ),
                    }
                )
                continue
            selected_models.add((model_id, node_id))
            if not node.get("allowed_tools"):
                continue
            requirements.add((model_id, node_id, "tools"))

    if (
        isinstance(default_model_id, str)
        and default_model_id.strip()
        and not any(model_id == default_model_id for model_id, _ in selected_models)
    ):
        selected_models.add((default_model_id, None))

    if embedding_model_id and _has_semantic_conditions(config):
        requirements.add((embedding_model_id, None, "embeddings"))

    if not requirements and not selected_models:
        return warnings

    model_ids = {model_id for model_id, _, _ in requirements}
    model_ids.update(model_id for model_id, _ in selected_models)
    models = await db.scalars(
        select(LlmModel)
        .where(LlmModel.model_id.in_(model_ids))
        .order_by(LlmModel.model_id, LlmModel.version.desc())
    )
    latest_models: dict[str, LlmModel] = {}
    for model in models:
        latest_models.setdefault(model.model_id, model)

    for model_id, node_id in sorted(
        selected_models, key=lambda item: (item[0], item[1] or "")
    ):
        model = latest_models.get(model_id)
        if model is None or not model.is_active:
            warnings.append(
                {
                    "model_id": model_id,
                    "node_id": node_id,
                    "setting": "model_id",
                    "status": "unavailable",
                    "message": (
                        f"Model {model_id!r} is not in the active platform catalog."
                    ),
                }
            )

    for model_id, node_id, setting in sorted(
        requirements, key=lambda item: (item[0], item[1] or "", item[2])
    ):
        model = latest_models.get(model_id)
        capability = model.capabilities.get(setting) if model is not None else None
        if capability is True:
            continue
        status = "incompatible" if capability is False else "unverified"
        if model is None:
            message = (
                f"Model {model_id!r} is not present in the catalog; "
                f"support for {setting!r} could not be verified."
            )
        elif status == "incompatible":
            message = f"Model {model_id!r} explicitly does not support {setting!r}."
        else:
            message = (
                f"Model {model_id!r} has no verified capability for {setting!r}."
            )
        warnings.append(
            {
                "model_id": model_id,
                "node_id": node_id,
                "setting": setting,
                "status": status,
                "message": message,
            }
        )
    return warnings


async def _require_configuration_access(
    db: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
) -> None:
    await require_project_access(db, principal, project_id, permission=ProjectPermission.MANAGE)
    await check_access(
        db,
        account_id=principal.account_id,
        action="configuration",
        project_id=project_id,
    )


def _validate_config(config: dict[str, Any], *, published: bool = False) -> None:
    if not isinstance(config, dict):
        raise AgentConfigValidationError(
            "Agent configuration must be a JSON object",
            details=[
                ValidationIssue(
                    field="config",
                    reason="Agent configuration must be a JSON object",
                )
            ],
        )
    unknown = config.keys() - RELEASE_CONFIG_KEYS
    if unknown:
        raise AgentConfigValidationError(
            f"Unsupported agent configuration fields: {sorted(unknown)}",
            details=[
                ValidationIssue(
                    field=format_field_path("config", (field,)),
                    reason="Unsupported agent configuration field",
                )
                for field in sorted(unknown)
            ],
        )
    _reject_excluded_fields(config)
    parsed_model_settings: AgentModelSettings | None = None
    model_settings = config.get("model_settings")
    if model_settings is not None:
        try:
            parsed_model_settings = AgentModelSettings.model_validate(
                model_settings,
                strict=True,
            )
        except ValidationError as exc:
            raise AgentConfigValidationError(
                "Invalid model_settings",
                details=[
                    ValidationIssue(
                        field=format_field_path("config", ("model_settings", *error["loc"])),
                        reason=error["msg"],
                    )
                    for error in exc.errors(include_input=False)
                ],
            ) from exc
    if "scenario_graph" in config:
        try:
            validate_scenario_graph(config["scenario_graph"])
        except ScenarioGraphValidationError as exc:
            raise AgentConfigValidationError(
                str(exc),
                details=[
                    ValidationIssue(
                        field=f"config.{issue.field}",
                        reason=issue.reason,
                    )
                    for issue in exc.details
                ],
            ) from exc
        if published:
            graph = ScenarioGraph.model_validate(config["scenario_graph"], strict=True)
            has_llm_node = any(
                isinstance(node, LlmNode)
                for scenario in graph.scenarios
                for node in scenario.nodes
            )
            if has_llm_node and (
                parsed_model_settings is None or parsed_model_settings.model_id is None
            ):
                raise AgentConfigValidationError(
                    "model_settings.model_id is required for published agents with LLM nodes",
                    details=[
                        ValidationIssue(
                            field="config.model_settings.model_id",
                            reason="Select an LLM model before publishing this agent",
                        )
                    ],
                )
    if "skills" in config:
        try:
            TypeAdapter(list[SkillDefinition]).validate_python(config["skills"], strict=True)
        except ValidationError as exc:
            raise AgentConfigValidationError(
                "Invalid skills configuration",
                details=[
                    ValidationIssue(
                        field=format_field_path("config", ("skills", *error["loc"])),
                        reason=error["msg"],
                    )
                    for error in exc.errors(include_input=False)
                ],
            ) from exc

    response_settings = config.get("response_settings")
    if response_settings is not None or published:
        try:
            settings = ResponseSettings.model_validate(response_settings)
        except ValidationError as exc:
            raise AgentConfigValidationError(
                "Invalid response_settings; unmatched_action must be 'handoff_to_operator'",
                details=[
                    ValidationIssue(
                        field=format_field_path(
                            "config",
                            ("response_settings", *error["loc"]),
                        ),
                        reason=error["msg"],
                    )
                    for error in exc.errors(include_input=False)
                ],
            ) from exc
        if published and settings.unmatched_action is None:
            raise AgentConfigValidationError(
                "response_settings.unmatched_action is required for published agents",
                details=[
                    ValidationIssue(
                        field="config.response_settings.unmatched_action",
                        reason="This field is required for published agents",
                    )
                ],
            )
    missing = RELEASE_CONFIG_KEYS - OPTIONAL_RELEASE_CONFIG_KEYS - config.keys()
    if published and missing:
        raise AgentConfigValidationError(
            f"Agent release is missing configuration fields: {sorted(missing)}",
            details=[
                ValidationIssue(
                    field=format_field_path("config", (field,)),
                    reason="This field is required for published agents",
                )
                for field in sorted(missing)
            ],
        )


def _reject_excluded_fields(value: Any, *, path: str = "config") -> None:
    if isinstance(value, dict):
        for key, nested_value in value.items():
            if not isinstance(key, str):
                raise AgentConfigValidationError(
                    "Agent configuration object keys must be strings",
                    details=[
                        ValidationIssue(
                            field=path,
                            reason="Object keys must be strings",
                        )
                    ],
                )
            normalized_key = key.casefold().replace("-", "_")
            key_path = format_field_path(path, (key,))
            if (
                normalized_key in EXCLUDED_CONFIG_KEYS
                or normalized_key.endswith("_credentials")
                or normalized_key.endswith(("_secret", "_token"))
                or normalized_key.startswith("catalog_")
                or normalized_key.startswith("knowledge_base")
            ):
                raise AgentConfigValidationError(
                    f"Agent configuration cannot contain excluded field {key!r}",
                    details=[
                        ValidationIssue(
                            field=key_path,
                            reason="This field is not allowed in agent configuration",
                        )
                    ],
                )
            _reject_excluded_fields(nested_value, path=key_path)
    elif isinstance(value, list):
        for index, item in enumerate(value):
            _reject_excluded_fields(
                item,
                path=format_field_path(path, (index,)),
            )


async def create_agent(db: AsyncSession, *, principal: Principal, project_id: str) -> Agent:
    _require_transaction(db)
    await require_project_access(db, principal, project_id, permission=ProjectPermission.MANAGE)
    locked_project = await db.scalar(
        select(Project).where(Project.id == project_id).with_for_update()
    )
    if locked_project is None:
        raise LookupError("Project not found")
    existing_agent_id = await db.scalar(select(Agent.id).where(Agent.project_id == project_id))
    if existing_agent_id is not None:
        raise AgentAlreadyExistsError("Project already has an agent")
    await check_access(
        db,
        account_id=principal.account_id,
        action="agent_create",
        project_id=project_id,
    )
    agent = Agent(project_id=project_id, status="draft")
    db.add(agent)
    await db.flush()
    db.add(
        AgentDraft(
            project_id=project_id,
            agent_id=agent.id,
            config={"response_settings": ResponseSettings().model_dump(exclude_none=True)},
        )
    )
    await db.flush()
    return agent


async def get_agent_state(
    db: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
) -> tuple[Agent, AgentDraft]:
    _require_transaction(db)
    await require_project_access(db, principal, project_id, permission=ProjectPermission.READ)
    agent = await db.scalar(select(Agent).where(Agent.project_id == project_id))
    if agent is None:
        raise LookupError("Agent not found")
    draft = await db.scalar(
        select(AgentDraft).where(
            AgentDraft.project_id == project_id,
            AgentDraft.agent_id == agent.id,
        )
    )
    if draft is None:
        raise RuntimeError(f"Agent draft is missing for project {project_id}")
    return agent, draft


async def get_agent_release(
    db: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    release_id: str,
) -> AgentRelease:
    _require_transaction(db)
    await require_project_access(db, principal, project_id, permission=ProjectPermission.READ)
    release = await db.scalar(
        select(AgentRelease).where(
            AgentRelease.project_id == project_id,
            AgentRelease.id == release_id,
        )
    )
    if release is None:
        raise LookupError("Agent release not found")
    return release


async def save_agent_draft(
    db: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    config: dict[str, Any],
    expected_revision: int,
    layout: dict[str, Any] | None = None,
) -> AgentDraft:
    _require_transaction(db)
    await _require_configuration_access(db, principal=principal, project_id=project_id)
    canonical_config = _canonicalize_config(config)
    _validate_config(canonical_config)
    agent = await db.scalar(select(Agent).where(Agent.project_id == project_id).with_for_update())
    if agent is None:
        raise LookupError(f"No agent exists for project {project_id!r}")

    draft = await db.scalar(
        select(AgentDraft)
        .where(
            AgentDraft.project_id == project_id,
            AgentDraft.agent_id == agent.id,
        )
        .with_for_update()
    )
    if draft is None:
        raise AgentDraftRevisionConflictError(current_revision=0)
    if draft.revision != expected_revision:
        raise AgentDraftRevisionConflictError(current_revision=draft.revision)
    draft.config = canonical_config
    if layout is not None:
        draft.layout = deepcopy(layout)
    draft.revision += 1
    await db.flush()
    return draft


async def _switch_project_dialogs_to_release(
    db: AsyncSession, *, project_id: str, release_id: str
) -> None:
    dialogs = (
        await db.scalars(
            select(DialogSession)
            .where(
                DialogSession.project_id == project_id,
                DialogSession.release_id != release_id,
            )
            .order_by(DialogSession.id)
            .with_for_update()
        )
    ).all()
    release = await db.scalar(
        select(AgentRelease).where(
            AgentRelease.project_id == project_id,
            AgentRelease.id == release_id,
        )
    )
    if release is None:
        raise LookupError(
            f"Agent release {release_id!r} does not exist in project {project_id!r}"
        )
    release_snapshot = await get_verified_release_runtime_snapshot(db, release)
    graph = validate_scenario_graph(release_snapshot.get("scenario_graph"))

    for dialog in dialogs:
        if not is_resumable_llm_cursor(
            graph,
            scenario_id=dialog.active_scenario_id,
            node_id=dialog.active_node_id,
        ):
            dialog.active_scenario_id = None
            dialog.active_node_id = None
        dialog.release_id = release_id
        dialog.version += 1


async def publish_agent_release(
    db: AsyncSession, *, principal: Principal, project_id: str
) -> AgentRelease:
    _require_transaction(db)
    await require_project_access(db, principal, project_id, permission=ProjectPermission.MANAGE)
    await check_access(
        db,
        account_id=principal.account_id,
        action="configuration",
        project_id=project_id,
    )
    agent = await db.scalar(select(Agent).where(Agent.project_id == project_id).with_for_update())
    if agent is None:
        raise LookupError(f"No agent exists for project {project_id!r}")

    draft = await db.scalar(
        select(AgentDraft)
        .where(
            AgentDraft.project_id == project_id,
            AgentDraft.agent_id == agent.id,
        )
        .with_for_update()
    )
    if draft is None:
        raise LookupError(f"No draft exists for agent {agent.id!r}")
    canonical_config = _canonicalize_config(draft.config)
    _validate_config(canonical_config, published=True)
    uses_semantic_embeddings = _has_semantic_conditions(canonical_config)
    knowledge_settings = (
        await get_active_knowledge_settings(db, project_id=project_id)
        if uses_semantic_embeddings
        else None
    )
    embedding_model_id = (
        knowledge_settings.embedding_model_id
        if knowledge_settings is not None
        else None
    )
    if uses_semantic_embeddings and embedding_model_id is None:
        raise AgentConfigValidationError(
            "A release with semantic conditions requires a project embedding model"
        )
    compatibility_warnings = await _agent_model_compatibility_warnings(
        db,
        canonical_config,
        embedding_model_id=embedding_model_id,
    )
    incompatible = [
        warning
        for warning in compatibility_warnings
        if warning["status"] == "incompatible"
    ]
    if incompatible:
        raise AgentConfigValidationError(
            "Agent model settings are incompatible with selected models",
            details=[
                ValidationIssue(
                    field=(
                        f"config.scenario_graph.node.{warning['node_id']}.allowed_tools"
                        if warning["setting"] == "tools" and warning["node_id"]
                        else f"config.model_settings.{warning['setting']}"
                    ),
                    reason=str(warning["message"]),
                )
                for warning in incompatible
            ],
        )
    model_price_versions = await _pin_model_price_versions(
        db,
        _configured_model_ids(canonical_config),
        embedding_model_id=embedding_model_id,
    )
    draft.config = canonical_config

    latest_version = await db.scalar(
        select(func.max(AgentRelease.version)).where(AgentRelease.agent_id == agent.id)
    )
    release = AgentRelease(
        project_id=project_id,
        agent_id=agent.id,
        version=(latest_version or 0) + 1,
        snapshot={
            **deepcopy(canonical_config),
            "model_price_versions": model_price_versions,
            "embedding_model_id": embedding_model_id,
            "response_settings": ResponseSettings.model_validate(
                canonical_config.get("response_settings", {})
            ).model_dump(exclude_none=True),
        },
    )
    db.add(release)
    await db.flush()
    agent.active_release_id = release.id
    if agent.status == "draft":
        agent.status = "active"
    await _switch_project_dialogs_to_release(db, project_id=project_id, release_id=release.id)
    await db.flush()
    return release


async def rollback_agent_release(
    db: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    release_id: str,
) -> None:
    _require_transaction(db)
    await require_project_access(db, principal, project_id, permission=ProjectPermission.MANAGE)
    await check_access(
        db,
        account_id=principal.account_id,
        action="configuration",
        project_id=project_id,
    )
    agent = await db.scalar(select(Agent).where(Agent.project_id == project_id).with_for_update())
    if agent is None:
        raise LookupError(f"No agent exists for project {project_id!r}")

    release = await db.scalar(
        select(AgentRelease).where(
            AgentRelease.project_id == project_id,
            AgentRelease.agent_id == agent.id,
            AgentRelease.id == release_id,
        )
    )
    if release is None:
        raise LookupError(f"Release {release_id!r} does not belong to project {project_id!r}")

    agent.active_release_id = release.id
    await _switch_project_dialogs_to_release(db, project_id=project_id, release_id=release.id)
    await db.flush()
