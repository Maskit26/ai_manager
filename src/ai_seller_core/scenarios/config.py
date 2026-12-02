from __future__ import annotations

from typing import Annotated, Literal

from pydantic import BaseModel, ConfigDict, Field, ValidationError, field_validator

NonEmptyString = Annotated[str, Field(min_length=1)]


class ScenarioGraphValidationError(ValueError):
    pass


class _StrictModel(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class ResponseSettings(_StrictModel):
    model_config = ConfigDict(extra="allow", strict=True)

    unmatched_action: Literal["handoff_to_operator"] | None = None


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
    match_type: Literal["exact", "partial"]
    value: Annotated[list[NonEmptyString], Field(min_length=1)]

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


ScenarioNode = Annotated[
    TriggerNode | ConditionNode | ActionNode | EndNode,
    Field(discriminator="type"),
]


class ScenarioEdge(_StrictModel):
    source: NonEmptyString
    target: NonEmptyString
    branch: Literal["true", "false"] | None = None


class Scenario(_StrictModel):
    id: NonEmptyString
    group_id: NonEmptyString
    enabled: bool
    priority: int
    entry_node_id: NonEmptyString
    nodes: Annotated[list[ScenarioNode], Field(min_length=1)]
    edges: list[ScenarioEdge]


class ScenarioGraph(_StrictModel):
    schema_version: Literal[1]
    groups: list[ScenarioGroup]
    scenarios: list[Scenario]


MAX_SCENARIO_NODES = 64


def validate_scenario_graph(value: object) -> ScenarioGraph:
    try:
        graph = ScenarioGraph.model_validate(value)
    except ValidationError as exc:
        details = "; ".join(
            f"{'.'.join(str(part) for part in error['loc'])}: {error['msg']}"
            for error in exc.errors(include_input=False)
        )
        raise ScenarioGraphValidationError(
            f"Invalid scenario_graph: {details}"
        ) from exc

    group_ids = [group.id for group in graph.groups]
    if len(group_ids) != len(set(group_ids)):
        raise ScenarioGraphValidationError("Scenario group IDs must be unique")

    scenario_ids = [scenario.id for scenario in graph.scenarios]
    if len(scenario_ids) != len(set(scenario_ids)):
        raise ScenarioGraphValidationError("Scenario IDs must be unique")

    for scenario in graph.scenarios:
        if scenario.group_id not in set(group_ids):
            raise ScenarioGraphValidationError(
                f"Scenario {scenario.id!r} references an unknown group"
            )
        _validate_scenario(scenario)

    return graph


def _validate_scenario(scenario: Scenario) -> None:
    if len(scenario.nodes) > MAX_SCENARIO_NODES:
        raise ScenarioGraphValidationError(
            f"Scenario {scenario.id!r} exceeds the {MAX_SCENARIO_NODES}-node limit"
        )

    node_by_id = {node.id: node for node in scenario.nodes}
    if len(node_by_id) != len(scenario.nodes):
        raise ScenarioGraphValidationError(
            f"Scenario {scenario.id!r} has duplicate node IDs"
        )

    entry = node_by_id.get(scenario.entry_node_id)
    trigger_nodes = [node for node in scenario.nodes if isinstance(node, TriggerNode)]
    if not isinstance(entry, TriggerNode) or trigger_nodes != [entry]:
        raise ScenarioGraphValidationError(
            f"Scenario {scenario.id!r} must have one trigger as its entry node"
        )

    outgoing: dict[str, list[ScenarioEdge]] = {
        node_id: [] for node_id in node_by_id
    }
    for edge in scenario.edges:
        if edge.source not in node_by_id or edge.target not in node_by_id:
            raise ScenarioGraphValidationError(
                f"Scenario {scenario.id!r} has an edge to an unknown node"
            )
        source = node_by_id[edge.source]
        if isinstance(source, ConditionNode):
            if edge.branch is None:
                raise ScenarioGraphValidationError(
                    f"Condition node {source.id!r} requires true/false branches"
                )
        elif edge.branch is not None:
            raise ScenarioGraphValidationError(
                "Only condition nodes may have branched edges"
            )
        outgoing[edge.source].append(edge)

    for node in scenario.nodes:
        edges = outgoing[node.id]
        if isinstance(node, EndNode):
            if edges:
                raise ScenarioGraphValidationError(
                    f"End node {node.id!r} must not have outgoing edges"
                )
        elif isinstance(node, ConditionNode):
            if len(edges) != 2 or {edge.branch for edge in edges} != {"true", "false"}:
                raise ScenarioGraphValidationError(
                    f"Condition node {node.id!r} requires one true and one false edge"
                )
        elif len(edges) != 1:
            raise ScenarioGraphValidationError(
                f"Node {node.id!r} must have exactly one outgoing edge"
            )

    visiting: set[str] = set()
    visited: set[str] = set()

    def visit(node_id: str) -> None:
        if node_id in visiting:
            raise ScenarioGraphValidationError(
                f"Scenario {scenario.id!r} must not contain cycles"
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
        raise ScenarioGraphValidationError(
            f"Scenario {scenario.id!r} contains unreachable nodes"
        )
