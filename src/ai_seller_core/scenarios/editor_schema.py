from __future__ import annotations

from typing import Any

from ai_seller_core.dialog import catalog_tools as _catalog_tools  # noqa: F401
from ai_seller_core.dialog import knowledge_search as _knowledge_search  # noqa: F401
from ai_seller_core.dialog.tool_executor import DEFAULT_TOOL_REGISTRY, ToolRegistry
from ai_seller_core.scenarios.config import RagSettings, ScenarioGraph
from ai_seller_core.scenarios.migration import CURRENT_SCENARIO_GRAPH_VERSION

NODE_UI_METADATA: dict[str, dict[str, Any]] = {
    "trigger": {
        "label": "Триггер",
        "category": "entry",
        "fields": {
            "id": {"control": "text"},
            "type": {"control": "readonly"},
            "event": {"control": "readonly"},
        },
        "inputs": 0,
        "outputs": "single",
    },
    "condition": {
        "label": "Условие",
        "category": "logic",
        "fields": {
            "id": {"control": "text"},
            "type": {"control": "readonly"},
            "match_mode": {"control": "select"},
            "conditions": {"control": "condition-list"},
        },
        "inputs": 1,
        "outputs": {"handles": ["true", "false"]},
    },
    "action": {
        "label": "Сообщение",
        "category": "action",
        "fields": {
            "id": {"control": "text"},
            "type": {"control": "readonly"},
            "action": {"control": "readonly"},
            "text_variants": {"control": "textarea-list", "min_items": 1, "max_items": 5},
        },
        "inputs": 1,
        "outputs": "single",
    },
    "end": {
        "label": "Конец",
        "category": "terminal",
        "fields": {
            "id": {"control": "text"},
            "type": {"control": "readonly"},
        },
        "inputs": 1,
        "outputs": 0,
    },
    "llm": {
        "label": "LLM",
        "category": "ai",
        "fields": {
            "id": {"control": "text"},
            "type": {"control": "readonly"},
            "model_id": {
                "control": "select",
                "options_source": "llm_model_catalog",
                "required": False,
            },
            "goal": {"control": "textarea"},
            "completion_condition": {"control": "textarea"},
            "outcomes": {"control": "outcome-list"},
            "allowed_tools": {
                "control": "multiselect",
                "options_source": "tool_catalog",
            },
            "extraction_schema": {"control": "extraction-list"},
            "rag_sources": {
                "control": "multiselect",
                "label": "Поиск перед ответом",
                "options": [
                    {"value": "knowledge", "label": "База знаний"},
                    {"value": "prices", "label": "Прайсы"},
                ],
                "visible_when": {"rag.mode": "on_demand"},
                "description": "Источники должны быть готовы и разрешены в allowed_tools.",
            },
        },
        "inputs": 1,
        "outputs": "outcomes",
    },
}


def build_editor_schema(tool_registry: ToolRegistry | None = None) -> dict[str, Any]:
    registry = tool_registry or DEFAULT_TOOL_REGISTRY
    json_schema = ScenarioGraph.model_json_schema()
    definitions = json_schema["$defs"]
    node_type_schemas = {
        "trigger": definitions["TriggerNode"],
        "condition": definitions["ConditionNode"],
        "action": definitions["ActionNode"],
        "end": definitions["EndNode"],
        "llm": definitions["LlmNode"],
    }
    return {
        "schema_version": CURRENT_SCENARIO_GRAPH_VERSION,
        "scenario": {
            "label": "Сценарий",
            "fields": {
                "id": {"control": "readonly"},
                "name": {"control": "text", "required_for_new": True},
                "group_id": {"control": "select", "options_source": "scenario_groups"},
                "enabled": {"control": "switch"},
                "priority": {"control": "number"},
                "entry_node_id": {"control": "readonly"},
            },
        },
        "agent_fields": [
            {
                "path": "rag.mode",
                "label": "Когда использовать БЗ и прайсы",
                "control": "select",
                "default": "auto",
                "options": [
                    {"value": "auto", "label": "Автоматически"},
                    {"value": "always", "label": "Перед каждым ответом"},
                    {"value": "on_demand", "label": "В выбранных LLM-нодах"},
                ],
            },
            {
                "path": "model_settings.model_id",
                "label": "LLM model",
                "control": "select",
                "options_source": "llm_model_catalog",
            },
        ],
        "rag_json_schema": RagSettings.model_json_schema(),
        "nodes": [
            {
                "type": node_type,
                **NODE_UI_METADATA[node_type],
                "json_schema": node_schema,
            }
            for node_type, node_schema in node_type_schemas.items()
        ],
        "definitions": definitions,
        "tool_catalog": registry.editor_catalog(),
        "edge": {
            "source": {"type": "string", "required": True},
            "target": {"type": "string", "required": True},
            "branch": {
                "type": "string",
                "rules": {
                    "condition": {"required": True, "values": ["true", "false"]},
                    "llm": {
                        "required": True,
                        "values_from": {"field": "outcomes", "key": "id"},
                    },
                    "other": {"required": False, "allowed": False},
                },
            },
        },
        "layout": {
            "legacy_schema_versions": [1],
            "legacy_schema": {
                "schema_version": 1,
                "node_keying": "node_id",
                "viewport_scope": "global",
                "node_fields": ["position", "width", "height", "selected", "style"],
            },
            "legacy_migration": {
                "from_schema_version": 1,
                "rule": (
                    "For each scenario, map legacy nodes[node_id] to "
                    "scenarios[scenario_id].nodes[node_id] and copy the legacy "
                    "global viewport to that scenario. If node IDs were shared "
                    "between scenarios, copy the old position to each occurrence."
                ),
            },
            "schema": {
                "type": "object",
                "properties": {
                    "schema_version": {"type": "integer", "const": 2},
                    "scenarios": {
                        "type": "object",
                        "additionalProperties": {
                            "type": "object",
                            "properties": {
                                "nodes": {
                                    "type": "object",
                                    "additionalProperties": {
                                        "type": "object",
                                        "properties": {
                                            "position": {
                                                "type": "object",
                                                "properties": {
                                                    "x": {"type": "number"},
                                                    "y": {"type": "number"},
                                                },
                                                "required": ["x", "y"],
                                            },
                                            "width": {"type": "number", "minimum": 0},
                                            "height": {"type": "number", "minimum": 0},
                                            "selected": {"type": "boolean"},
                                            "style": {"type": "object"},
                                        },
                                        "additionalProperties": True,
                                    },
                                },
                                "viewport": {
                                    "type": "object",
                                    "properties": {
                                        "x": {"type": "number"},
                                        "y": {"type": "number"},
                                        "zoom": {"type": "number"},
                                    },
                                },
                            },
                            "additionalProperties": True,
                        },
                    },
                },
            },
        },
        "graph_json_schema": json_schema,
    }
