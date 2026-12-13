import asyncio
from decimal import Decimal

import pytest

from ai_seller_core.dialog.model_contract import ModelSettingsError, validate_model_settings
from ai_seller_core.persistence.agent_releases import (
    _agent_model_compatibility_warnings,
    _pin_model_price_versions,
)
from ai_seller_core.persistence.billing_models import LlmModel


class _MemoryRows:
    def __init__(self, models: list[LlmModel]) -> None:
        self.models = models

    def all(self) -> list[LlmModel]:
        return self.models

    def __iter__(self):
        return iter(self.models)


class _MemorySession:
    def __init__(self, models: list[LlmModel]) -> None:
        self.models = models

    async def scalars(self, _statement):
        return _MemoryRows(self.models)


def _model(model_id: str, capabilities: dict[str, object]) -> LlmModel:
    return LlmModel(
        model_id=model_id,
        version=1,
        name=model_id,
        is_active=True,
        input_price_per_1k=Decimal("-1"),
        output_price_per_1k=Decimal("-1"),
        capabilities=capabilities,
        provider_metadata={},
    )


def test_agent_model_compatibility_distinguishes_unsupported_and_unverified():
    config = {
        "model_settings": {"model_id": "base-model", "temperature": 0.5},
        "scenario_graph": {"scenarios": []},
    }

    incompatible = asyncio.run(
        _agent_model_compatibility_warnings(
            _MemorySession([_model("base-model", {"temperature": False})]),
            config,
        )
    )
    unverified = asyncio.run(
        _agent_model_compatibility_warnings(
            _MemorySession([_model("base-model", {})]),
            config,
        )
    )

    assert incompatible[0]["status"] == "incompatible"
    assert unverified[0]["status"] == "unverified"
    assert incompatible[0]["setting"] == unverified[0]["setting"] == "temperature"


def test_agent_model_compatibility_checks_node_model_override_and_tools():
    config = {
        "model_settings": {"model_id": "base-model", "temperature": 0.5},
        "scenario_graph": {
            "scenarios": [
                {
                    "nodes": [
                        {
                            "id": "llm-node",
                            "type": "llm",
                            "model_id": "node-model",
                            "allowed_tools": ["search"],
                        }
                    ]
                }
            ]
        },
    }
    warnings = asyncio.run(
        _agent_model_compatibility_warnings(
            _MemorySession(
                [
                    _model("base-model", {"temperature": False}),
                    _model("node-model", {"temperature": True, "tools": False}),
                ]
            ),
            config,
        )
    )

    warning_details = {
        (warning["model_id"], warning["setting"], warning["status"])
        for warning in warnings
    }
    assert warning_details == {
        ("base-model", "temperature", "incompatible"),
        ("node-model", "tools", "incompatible"),
    }
    assert warnings[1]["node_id"] == "llm-node"


def test_agent_model_compatibility_reports_missing_or_inactive_node_model():
    config = {
        "model_settings": {"model_id": "inactive-model"},
        "scenario_graph": {
            "scenarios": [
                {"nodes": [{"id": "llm-node", "type": "llm"}]}
            ]
        },
    }
    inactive_model = _model("inactive-model", {})
    inactive_model.is_active = False

    warnings = asyncio.run(
        _agent_model_compatibility_warnings(
            _MemorySession([inactive_model]),
            config,
        )
    )

    assert warnings == [
        {
            "model_id": "inactive-model",
            "node_id": "llm-node",
            "setting": "model_id",
            "status": "unavailable",
            "message": "Model 'inactive-model' is not in the active platform catalog.",
        }
    ]


def test_agent_model_compatibility_warns_if_node_has_no_effective_model_id():
    config = {
        "model_settings": {},
        "scenario_graph": {
            "scenarios": [{"nodes": [{"id": "llm-node", "type": "llm"}]}]
        },
    }

    warnings = asyncio.run(
        _agent_model_compatibility_warnings(_MemorySession([]), config)
    )

    assert warnings[0]["model_id"] is None
    assert warnings[0]["node_id"] == "llm-node"
    assert warnings[0]["setting"] == "model_id"
    assert warnings[0]["status"] == "unverified"


def test_runtime_allows_unknown_temperature_capability_but_rejects_explicit_false():
    assert validate_model_settings(
        {"temperature": 0.5},
        capabilities={},
    ) == {"temperature": 0.5}

    with pytest.raises(ModelSettingsError, match="does not support temperature"):
        validate_model_settings(
            {"temperature": 0.5},
            capabilities={"temperature": False},
        )


def test_semantic_embedding_model_with_unknown_capability_is_not_pinned():
    config = {
        "model_settings": {},
        "scenario_graph": {
            "scenarios": [
                {
                    "nodes": [
                        {
                            "conditions": [
                                {"match_type": "semantic", "values": ["question"]}
                            ]
                        }
                    ]
                }
            ]
        },
    }
    embedding_model = _model(
        "embedding-model",
        {"context_window_tokens": 100},
    )
    warnings = asyncio.run(
        _agent_model_compatibility_warnings(
            _MemorySession([embedding_model]),
            config,
            embedding_model_id="embedding-model",
        )
    )
    versions = asyncio.run(
        _pin_model_price_versions(_MemorySession([embedding_model]), set())
    )
    assert versions == {}
    assert "embedding-model" not in versions

    assert warnings[0]["setting"] == "embeddings"
    assert warnings[0]["status"] == "unverified"


def test_semantic_embedding_model_explicitly_without_embeddings_is_rejected():
    model = _model(
        "embedding-model",
        {"embeddings": False, "context_window_tokens": 100},
    )
    config = {
        "model_settings": {},
        "scenario_graph": {
            "scenarios": [
                {
                    "nodes": [
                        {
                            "conditions": [
                                {"match_type": "semantic", "values": ["question"]}
                            ]
                        }
                    ]
                }
            ]
        },
    }
    warnings = asyncio.run(
        _agent_model_compatibility_warnings(
            _MemorySession([model]),
            config,
            embedding_model_id="embedding-model",
        )
    )
    assert warnings[0]["setting"] == "embeddings"
    assert warnings[0]["status"] == "incompatible"
    assert "does not support 'embeddings'" in warnings[0]["message"]
    versions = asyncio.run(_pin_model_price_versions(_MemorySession([model]), set()))
    assert versions == {}
    assert "embedding-model" not in versions
