from __future__ import annotations

from types import SimpleNamespace

import pytest

from ai_seller_core.jobs import inbox_handler


@pytest.mark.anyio
async def test_runtime_embedding_model_comes_from_active_knowledge_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    session = object()

    async def active_settings(db: object, *, project_id: str) -> SimpleNamespace:
        assert db is session
        assert project_id == "project-1"
        return SimpleNamespace(active_generation_id="generation-1")

    async def active_generation(
        db: object,
        *,
        project_id: str,
        generation_id: str | None,
    ) -> SimpleNamespace:
        assert db is session
        assert project_id == "project-1"
        assert generation_id == "generation-1"
        return SimpleNamespace(status="active", model_id="embedding-model-v2")

    monkeypatch.setattr(inbox_handler, "get_active_knowledge_settings", active_settings)
    monkeypatch.setattr(inbox_handler, "get_active_knowledge_generation", active_generation)

    model_id = await inbox_handler._active_knowledge_generation_model_id(
        session,
        project_id="project-1",
    )

    assert model_id == "embedding-model-v2"


@pytest.mark.anyio
async def test_runtime_embedding_model_is_unavailable_without_active_generation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def no_settings(db: object, *, project_id: str) -> None:
        del db, project_id
        return None

    async def no_generation(
        db: object,
        *,
        project_id: str,
        generation_id: str | None,
    ) -> None:
        del db, project_id, generation_id
        return None

    monkeypatch.setattr(inbox_handler, "get_active_knowledge_settings", no_settings)
    monkeypatch.setattr(inbox_handler, "get_active_knowledge_generation", no_generation)

    model_id = await inbox_handler._active_knowledge_generation_model_id(
        object(),
        project_id="project-1",
    )

    assert model_id is None
