from __future__ import annotations

import pytest

from ai_seller_core.persistence.agent_releases import (
    AgentConfigValidationError,
    _validate_config,
)


def _published_config(*, model_id: str | None, node_model_id: str | None = None):
    llm_node = {
        "id": "llm",
        "type": "llm",
        "goal": "Greet the user",
        "completion_condition": "Greeting delivered",
        "outcomes": [{"id": "done", "description": "Greeting complete"}],
    }
    if node_model_id is not None:
        llm_node["model_id"] = node_model_id

    return {
        "prompt": "You are a helpful sales assistant.",
        "tone": "friendly",
        "model_settings": {"model_id": model_id},
        "sales_rules": [],
        "functions": [],
        "response_settings": {"unmatched_action": "handoff_to_operator"},
        "scenario_graph": {
            "schema_version": 2,
            "groups": [{"id": "default", "name": "Default"}],
            "scenarios": [
                {
                    "id": "greeting",
                    "group_id": "default",
                    "enabled": True,
                    "priority": 1,
                    "entry_node_id": "trigger",
                    "nodes": [
                        {
                            "id": "trigger",
                            "type": "trigger",
                            "event": "message.received",
                        },
                        llm_node,
                        {"id": "end", "type": "end"},
                    ],
                    "edges": [
                        {"source": "trigger", "target": "llm"},
                        {"source": "llm", "target": "end", "branch": "done"},
                    ],
                }
            ],
        },
    }


def test_published_llm_agent_requires_agent_model_id():
    with pytest.raises(AgentConfigValidationError, match="model_settings.model_id"):
        _validate_config(_published_config(model_id=None), published=True)


def test_published_llm_agent_accepts_default_and_node_model_ids():
    config = _published_config(
        model_id="provider/model-default",
        node_model_id="provider/model-node",
    )

    _validate_config(config, published=True)
