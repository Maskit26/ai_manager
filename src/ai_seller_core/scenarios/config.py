from __future__ import annotations

from decimal import Decimal
from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

from ai_seller_core.core.validation import ValidationIssue, format_field_path
from ai_seller_core.persistence.safe_json import is_protected_customer_field

NonEmptyString = Annotated[str, Field(min_length=1)]


class ScenarioGraphValidationError(ValueError):
    def __init__(
        self,
        message: str,
        details: list[ValidationIssue] | None = None,
    ) -> None:
        super().__init__(message)
        self.details = details or []


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class ResponseSettings(_StrictModel):
    model_config = ConfigDict(extra="allow", strict=True)

    unmatched_action: Literal["handoff_to_operator"] | None = None
    operator_accept_timeout_seconds: int = Field(default=30, ge=1)
    operator_search_window_minutes: int = Field(default=5, ge=1)
    after_missed_action: Literal["pause", "resume_on_unmatched"] = "resume_on_unmatched"


class ScenarioGroup(_StrictModel):
    id: NonEmptyString
    name: NonEmptyString

    @field_validator("id", "name")
    @classmethod
    def reject_blank_values(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("must not be blank")
        return value


class TextCondition(_StrictModel):
    field: Literal["event.text"]
    operator: Literal["text_match"]
    match_type: Literal["exact", "partial", "semantic"]
    value: Annotated[list[NonEmptyString], Field(min_length=1)]
    threshold: int = Field(default=70, ge=0, le=100)

    @field_validator("value")
    @classmethod
    def reject_blank_values(cls, values: list[str]) -> list[str]:
        if any(not value.strip() for value in values):
            raise ValueError("match values must not be blank")
        return values


class TriggerNode(_StrictModel):
    id: NonEmptyString
    type: Literal["trigger"]
    event: Literal["message.received"]


class ConditionNode(_StrictModel):
    id: NonEmptyString
    type: Literal["condition"]
    match_mode: Literal["all", "any"]
    conditions: Annotated[list[TextCondition], Field(min_length=1)]


class ActionNode(_StrictModel):
    id: NonEmptyString
    type: Literal["action"]
    action: Literal["send_message"]
    text_variants: Annotated[list[NonEmptyString], Field(min_length=1, max_length=5)]

    @field_validator("text_variants")
    @classmethod
    def reject_blank_values(cls, values: list[str]) -> list[str]:
        if any(not value.strip() for value in values):
            raise ValueError("text variants must not be blank")
        return values


class EndNode(_StrictModel):
    id: NonEmptyString
    type: Literal["end"]


class LlmOutcome(_StrictModel):
    id: NonEmptyString
    description: NonEmptyString

    @field_validator("id", "description")
    @classmethod
    def reject_blank_values(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("LLM outcome fields must not be blank")
        return value


class ExtractionField(_StrictModel):
    key: NonEmptyString
    type: Literal["string", "integer", "decimal", "boolean"]
    description: NonEmptyString
    required: bool

    @field_validator("key", "description")
    @classmethod
    def reject_blank_values(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("Extraction fields must not be blank")
        return value


class RagSettings(_StrictModel):
    mode: Literal["always", "auto", "on_demand"] = "auto"
    sources: list[Literal["knowledge", "prices"]] = Field(
        default_factory=lambda: ["knowledge", "prices"]
    )
    max_search_calls: Annotated[int, Field(strict=True, ge=0, le=2)] = 2
    max_product_lookups: Annotated[int, Field(strict=True, ge=0, le=5)] = 5
    max_cost_dancoin: Annotated[Decimal, Field(strict=False, ge=0, le=10000)] = Decimal("1")
    context_token_budget: Annotated[int, Field(strict=True, ge=1, le=4000)] = 4000

    @field_validator("sources")
    @classmethod
    def unique_sources(cls, values: list[str]) -> list[str]:
        if len(values) != len(set(values)):
            raise ValueError("RAG sources must be unique")
        return values


class LlmNode(_StrictModel):
    id: NonEmptyString
    type: Literal["llm"]
    model_id: NonEmptyString | None = None
    goal: NonEmptyString
    completion_condition: NonEmptyString
    outcomes: Annotated[list[LlmOutcome], Field(min_length=1)]
    allowed_tools: list[NonEmptyString] = Field(default_factory=list)
    rag_sources: list[Literal["knowledge", "prices"]] = Field(default_factory=list)
    extraction_schema: list[ExtractionField] = Field(default_factory=list)

    @field_validator("goal", "completion_condition")
    @classmethod
    def reject_blank_text(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("LLM node text fields must not be blank")
        return value

    @field_validator("allowed_tools", "rag_sources")
    @classmethod
    def validate_allowed_tools(cls, values: list[str]) -> list[str]:
        if any(not value.strip() for value in values):
            raise ValueError("Allowed tool IDs must not be blank")
        if len(values) != len(set(values)):
            raise ValueError("Allowed tool IDs must be unique")
        return values


class SkillDefinition(_StrictModel):
    id: NonEmptyString
    name: NonEmptyString
    description: NonEmptyString
    instructions: NonEmptyString


ScenarioNode = Annotated[
    TriggerNode | ConditionNode | ActionNode | EndNode | LlmNode,
    Field(discriminator="type"),
]


class ScenarioEdge(_StrictModel):
    source: NonEmptyString
    target: NonEmptyString
    branch: NonEmptyString | None = None


class Scenario(_StrictModel):
    id: NonEmptyString
    name: NonEmptyString | None = None
    group_id: NonEmptyString
    enabled: bool
    priority: int
    entry_node_id: NonEmptyString
    nodes: Annotated[list[ScenarioNode], Field(min_length=1)]
    edges: list[ScenarioEdge]

    @field_validator("name")
    @classmethod
    def reject_blank_name(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("scenario name must not be blank")
        return value


class ScenarioGraph(_StrictModel):
    schema_version: Literal[1, 2]
    groups: list[ScenarioGroup]
    scenarios: list[Scenario]


MAX_SCENARIO_NODES = 64
FORBIDDEN_COMMERCIAL_EXTRACTION_KEYS = frozenset(
    {
        "availability",
        "delivery_cost",
        "delivery_price",
        "inventory",
        "price",
        "quantity_available",
        "sku",
        "stock",
        "unit_price",
    }
)


def validate_scenario_graph(value: object) -> ScenarioGraph:
    try:
        graph = ScenarioGraph.model_validate(value)
    except ValidationError as exc:
        issues = [
            ValidationIssue(
                field=format_field_path("scenario_graph", error["loc"]),
                reason=error["msg"],
            )
            for error in exc.errors(include_input=False)
        ]
        details = "; ".join(f"{issue.field}: {issue.reason}" for issue in issues)
        raise ScenarioGraphValidationError(
            f"Invalid scenario_graph: {details}",
            details=issues,
        ) from exc

    group_ids = [group.id for group in graph.groups]
    if len(group_ids) != len(set(group_ids)):
        raise ScenarioGraphValidationError(
            "Scenario group IDs must be unique",
            details=[
                ValidationIssue(
                    field="scenario_graph.groups",
                    reason="Group IDs must be unique",
                )
            ],
        )

    scenario_ids = [scenario.id for scenario in graph.scenarios]
    if len(scenario_ids) != len(set(scenario_ids)):
        raise ScenarioGraphValidationError(
            "Scenario IDs must be unique",
            details=[
                ValidationIssue(
                    field="scenario_graph.scenarios",
                    reason="Scenario IDs must be unique",
                )
            ],
        )

    for scenario_index, scenario in enumerate(graph.scenarios):
        if scenario.group_id not in set(group_ids):
            raise ScenarioGraphValidationError(
                f"Scenario {scenario.id!r} references an unknown group",
                details=[
                    ValidationIssue(
                        field=format_field_path(
                            "scenario_graph",
                            ("scenarios", scenario_index, "group_id"),
                        ),
                        reason=f"Unknown group ID {scenario.group_id!r}",
                    )
                ],
            )
        _validate_scenario(
            scenario,
            scenario_index,
            schema_version=graph.schema_version,
        )

    return graph


def _validate_scenario(
    scenario: Scenario,
    scenario_index: int,
    *,
    schema_version: int,
) -> None:
    scenario_path = ("scenarios", scenario_index)
    if len(scenario.nodes) > MAX_SCENARIO_NODES:
        raise ScenarioGraphValidationError(
            f"Scenario {scenario.id!r} exceeds the {MAX_SCENARIO_NODES}-node limit",
            details=[
                ValidationIssue(
                    field=format_field_path("scenario_graph", (*scenario_path, "nodes")),
                    reason=f"Scenario exceeds the {MAX_SCENARIO_NODES}-node limit",
                )
            ],
        )

    node_by_id = {node.id: node for node in scenario.nodes}
    if len(node_by_id) != len(scenario.nodes):
        raise ScenarioGraphValidationError(
            f"Scenario {scenario.id!r} has duplicate node IDs",
            details=[
                ValidationIssue(
                    field=format_field_path("scenario_graph", (*scenario_path, "nodes")),
                    reason="Node IDs must be unique within a scenario",
                )
            ],
        )

    entry = node_by_id.get(scenario.entry_node_id)
    trigger_nodes = [node for node in scenario.nodes if isinstance(node, TriggerNode)]
    if not isinstance(entry, TriggerNode) or trigger_nodes != [entry]:
        raise ScenarioGraphValidationError(
            f"Scenario {scenario.id!r} must have one trigger as its entry node",
            details=[
                ValidationIssue(
                    field=format_field_path("scenario_graph", (*scenario_path, "entry_node_id")),
                    reason="The entry node must be the scenario's only trigger node",
                )
            ],
        )

    if schema_version == 1 and any(isinstance(node, LlmNode) for node in scenario.nodes):
        raise ScenarioGraphValidationError(
            "LLM nodes require scenario_graph schema version 2",
            details=[
                ValidationIssue(
                    field=format_field_path(
                        "scenario_graph",
                        ("schema_version",),
                    ),
                    reason="LLM nodes are supported only by scenario_graph v2",
                )
            ],
        )

    outgoing: dict[str, list[ScenarioEdge]] = {node_id: [] for node_id in node_by_id}
    for edge_index, edge in enumerate(scenario.edges):
        if edge.source not in node_by_id:
            raise ScenarioGraphValidationError(
                f"Scenario {scenario.id!r} has an edge to an unknown node",
                details=[
                    ValidationIssue(
                        field=format_field_path(
                            "scenario_graph",
                            (*scenario_path, "edges", edge_index, "source"),
                        ),
                        reason=f"Unknown node ID {edge.source!r}",
                    )
                ],
            )
        if edge.target not in node_by_id:
            raise ScenarioGraphValidationError(
                f"Scenario {scenario.id!r} has an edge to an unknown node",
                details=[
                    ValidationIssue(
                        field=format_field_path(
                            "scenario_graph",
                            (*scenario_path, "edges", edge_index, "target"),
                        ),
                        reason=f"Unknown node ID {edge.target!r}",
                    )
                ],
            )
        source = node_by_id[edge.source]
        if isinstance(source, ConditionNode | LlmNode):
            if edge.branch is None:
                raise ScenarioGraphValidationError(
                    f"Branched node {source.id!r} requires a branch",
                    details=[
                        ValidationIssue(
                            field=format_field_path(
                                "scenario_graph",
                                (*scenario_path, "edges", edge_index, "branch"),
                            ),
                            reason="Branched node edges require a branch",
                        )
                    ],
                )
        elif edge.branch is not None:
            raise ScenarioGraphValidationError(
                "Only condition and LLM nodes may have branched edges",
                details=[
                    ValidationIssue(
                        field=format_field_path(
                            "scenario_graph",
                            (*scenario_path, "edges", edge_index, "branch"),
                        ),
                        reason="Only condition and LLM nodes may have branched edges",
                    )
                ],
            )
        outgoing[edge.source].append(edge)

    node_index_by_id = {node.id: index for index, node in enumerate(scenario.nodes)}
    for node in scenario.nodes:
        node_path = (*scenario_path, "nodes", node_index_by_id[node.id], "id")
        edges = outgoing[node.id]
        if isinstance(node, EndNode):
            if edges:
                raise ScenarioGraphValidationError(
                    f"End node {node.id!r} must not have outgoing edges",
                    details=[
                        ValidationIssue(
                            field=format_field_path("scenario_graph", node_path),
                            reason="End nodes must not have outgoing edges",
                        )
                    ],
                )
        elif isinstance(node, ConditionNode):
            if len(edges) != 2 or {edge.branch for edge in edges} != {"true", "false"}:
                raise ScenarioGraphValidationError(
                    f"Condition node {node.id!r} requires one true and one false edge",
                    details=[
                        ValidationIssue(
                            field=format_field_path("scenario_graph", node_path),
                            reason="Condition nodes require one true and one false edge",
                        )
                    ],
                )
        elif isinstance(node, LlmNode):
            outcome_ids = [outcome.id for outcome in node.outcomes]
            if len(outcome_ids) != len(set(outcome_ids)):
                raise ScenarioGraphValidationError(
                    f"LLM node {node.id!r} has duplicate outcome IDs",
                    details=[
                        ValidationIssue(
                            field=format_field_path("scenario_graph", node_path),
                            reason="LLM outcome IDs must be unique within a node",
                        )
                    ],
                )
            extraction_keys = [field.key for field in node.extraction_schema]
            if len(extraction_keys) != len(set(extraction_keys)):
                raise ScenarioGraphValidationError(
                    f"LLM node {node.id!r} has duplicate extraction keys",
                    details=[
                        ValidationIssue(
                            field=format_field_path(
                                "scenario_graph",
                                (*scenario_path, "nodes", node_index_by_id[node.id], "id"),
                            ),
                            reason="Extraction schema keys must be unique within a node",
                        )
                    ],
                )
            if any(is_protected_customer_field(key) for key in extraction_keys):
                raise ScenarioGraphValidationError(
                    "Customer contact, consent and verification fields are backend-owned",
                    details=[
                        ValidationIssue(
                            field=format_field_path("scenario_graph", node_path),
                            reason="Use the backend contact collection, not LLM extraction",
                        )
                    ],
                )
            commercial_keys = sorted(
                key
                for key in extraction_keys
                if key.casefold() in FORBIDDEN_COMMERCIAL_EXTRACTION_KEYS
            )
            if commercial_keys:
                raise ScenarioGraphValidationError(
                    f"LLM node {node.id!r} declares commercial extraction keys",
                    details=[
                        ValidationIssue(
                            field=format_field_path(
                                "scenario_graph",
                                (
                                    *scenario_path,
                                    "nodes",
                                    node_index_by_id[node.id],
                                    "id",
                                ),
                            ),
                            reason=(
                                "Commercial facts must come from authoritative tools: "
                                f"{commercial_keys}"
                            ),
                        )
                    ],
                )
            if len(edges) != len(outcome_ids) or {edge.branch for edge in edges} != set(
                outcome_ids
            ):
                raise ScenarioGraphValidationError(
                    f"LLM node {node.id!r} requires one edge per outcome",
                    details=[
                        ValidationIssue(
                            field=format_field_path("scenario_graph", node_path),
                            reason="Every LLM outcome requires exactly one outgoing edge",
                        )
                    ],
                )
        elif len(edges) != 1:
            raise ScenarioGraphValidationError(
                f"Node {node.id!r} must have exactly one outgoing edge",
                details=[
                    ValidationIssue(
                        field=format_field_path("scenario_graph", node_path),
                        reason="This node must have exactly one outgoing edge",
                    )
                ],
            )

    visiting: set[str] = set()
    visited: set[str] = set()

    def visit(node_id: str) -> None:
        if node_id in visiting:
            raise ScenarioGraphValidationError(
                f"Scenario {scenario.id!r} must not contain cycles",
                details=[
                    ValidationIssue(
                        field=format_field_path(
                            "scenario_graph",
                            (
                                *scenario_path,
                                "nodes",
                                node_index_by_id[node_id],
                                "id",
                            ),
                        ),
                        reason=f"Node {node_id!r} is part of a cycle",
                    )
                ],
            )
        if node_id in visited:
            return
        visiting.add(node_id)
        for edge in outgoing[node_id]:
            visit(edge.target)
        visiting.remove(node_id)
        visited.add(node_id)

    visit(scenario.entry_node_id)
    if visited != set(node_by_id):
        unreachable = sorted(set(node_by_id) - visited)
        raise ScenarioGraphValidationError(
            f"Scenario {scenario.id!r} contains unreachable nodes",
            details=[
                ValidationIssue(
                    field=format_field_path("scenario_graph", (*scenario_path, "nodes")),
                    reason=f"Unreachable node IDs: {unreachable}",
                )
            ],
        )
