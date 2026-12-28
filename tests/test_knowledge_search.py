"""Knowledge retrieval bounds plus acceptance on the shared real-engine fixture."""

import hashlib
import json
from types import SimpleNamespace
from uuid import uuid4

import pytest
from pydantic import ValidationError

from ai_seller_core.dialog import knowledge_search
from ai_seller_core.dialog.embedding_provider import EmbeddingResult
from ai_seller_core.dialog.runtime import ToolCall
from ai_seller_core.dialog.tool_executor import DEFAULT_TOOL_REGISTRY, ToolRegistry
from ai_seller_core.persistence.catalog_models import KbChunk, KbDocument, KnowledgeGeneration
from ai_seller_core.persistence.knowledge_service import get_active_knowledge_settings
from ai_seller_core.persistence.search_index import SearchIndexOperationError


def test_knowledge_search_is_registered_in_default_tool_registry():
    tools = DEFAULT_TOOL_REGISTRY.available_tools(
        project_id="project", allowed_names=["knowledge.search"]
    )
    assert [item["function"]["name"] for item in tools] == ["knowledge.search"]


@pytest.mark.parametrize(
    "arguments",
    [
        {"query": ""},
        {"query": "x", "top_k": 6},
        {"query": "x", "top_k": True},
        {"query": "x", "document_id": '" OR project_id != "x"'},
        {"query": "x", "search_type": "keyword"},
    ],
)
def test_tool_arguments_reject_untrusted_search_controls(arguments):
    with pytest.raises(ValidationError):
        knowledge_search.KnowledgeSearchArguments.model_validate(arguments)


def test_context_budget_includes_unicode_and_source_metadata():
    document = KbDocument(
        id=str(uuid4()),
        project_id="p",
        source_key="guide",
        version=2,
        filename="guide.txt",
        format="txt",
        title="Guide",
    )
    chunk = KbChunk(
        id=str(uuid4()),
        document_id=document.id,
        project_id="p",
        chunk_index=0,
        content="\u041f\u0440\u0438\u0432\u0435\u0442 \U0001f600 " * 300,
        source_metadata={
            "text_start": 0,
            "text_end": 1000,
            "storage_key": "private",
            "spans": [{"page": 2, "url": "private"}],
        },
    )
    result = knowledge_search._bounded_result(
        [(chunk.id, 0.9)],
        [(chunk, document)],
        SimpleNamespace(max_chunks=5, max_chunk_chars=1200, token_budget=700),
        "generation",
        5,
    )
    assert result["outcome"] == "found"
    assert len(json.dumps(result, ensure_ascii=False, separators=(",", ":")).encode()) + 32 <= 700
    assert len(result["chunks"][0]["content"]) < 1200
    assert "private" not in json.dumps(result)
    assert result["chunks"][0]["source"]["locations"] == [{"page": 2}]


async def verify_knowledge_retrieval(
    *,
    factory,
    cfg,
    index,
    admin,
    provider,
    api,
    uploaded_document,
    request,
    erase,
    run_deletion,
    project,
    session_id,
    monkeypatch,
    knowledge_file_factory,
):
    """Called by the live lifecycle fixture; no mocked database/search/billing path."""
    shipping_text = (
        "Delivery policy: parcels arrive in five business days. Contact support@example.com."
    )
    shipping = await uploaded_document(shipping_text)
    duplicate = await uploaded_document(shipping_text)
    refund = await uploaded_document(
        "Refund policy: reimbursement arrives in thirty calendar days."
    )
    revocation_document = await uploaded_document("Citation revocation probe text.")
    observed = []

    async def semantic_provider(*, texts):
        provider.calls += 1
        assert all("support@example.com" not in text for text in texts)
        vectors = []
        for text in texts:
            value = text.casefold()
            # Earlier lifecycle fixtures also mention delivery. Keep synthetic
            # relevance specific to these policies instead of creating score ties.
            if "refund policy" in value:
                vectors.append((0.0, 1.0, 0.0))
            elif "delivery policy" in value or value == "when will my parcel arrive?":
                vectors.append((1.0, 0.0, 0.0))
            elif value == "quantum orbital theorem":
                vectors.append((-1.0, -1.0, -1.0))
            else:
                vectors.append((0.0, 0.0, 1.0))
        return EmbeddingResult(vectors=tuple(vectors), input_tokens=3 * len(texts))

    monkeypatch.setattr(provider, "embed", semantic_provider)
    # This deterministic provider has different semantics from the lifecycle
    # provider. Give it its own identity so compatible-cache reuse stays truthful.
    from sqlalchemy import insert, select

    from ai_seller_core.persistence.billing_models import LlmModel
    from ai_seller_core.persistence.catalog_pipeline_models import CatalogGeneration

    async with factory() as db, db.begin():
        selected = await get_active_knowledge_settings(db, project_id=project)
        model = await db.scalar(
            select(LlmModel).where(
                LlmModel.model_id == selected.embedding_model_id,
                LlmModel.version == selected.embedding_model_version,
            )
        )
        assert model is not None
        values = {
            column.name: getattr(model, column.name)
            for column in LlmModel.__table__.columns
            if column.name != "id"
        }
        catalog_before = await db.scalar(
            select(CatalogGeneration.id).where(
                CatalogGeneration.project_id == project, CatalogGeneration.status == "active"
            )
        )
    values["model_id"] = "retrieval-fixture-" + uuid4().hex
    values["is_active"] = True
    monkeypatch.setattr(provider, "model_id", values["model_id"])
    async with factory() as db, db.begin():
        await db.execute(insert(LlmModel).values(**values))
    shared_path = f"/api/v1/projects/{project}/agent/embedding-settings"
    current = await api("GET", shared_path)
    selected = await api(
        "PATCH",
        shared_path,
        json={
            "embedding_model_id": values["model_id"],
            "embedding_model_version": values["version"],
        },
        headers={"If-Match": current.headers["etag"], "Idempotency-Key": str(uuid4())},
    )
    assert selected.status_code == 200, selected.text
    await admin.provision_space(
        model_id=values["model_id"],
        model_version=values["version"],
        dimension=3,
        index=admin.knowledge,
    )
    _, _, generation_id = await request(budget="1000")
    async with factory() as db:
        generation = await db.get(KnowledgeGeneration, generation_id)
        assert generation.status == "active", {
            "status": generation.status,
            "error_code": generation.error_code,
            "dimension": generation.dimension,
            "chunks": generation.total_chunks,
            "indexed_chunks": generation.indexed_chunks,
        }
        assert (await db.get(KnowledgeGeneration, generation_id)).dimension == 3
        assert (
            await db.scalar(
                select(CatalogGeneration.id).where(
                    CatalogGeneration.project_id == project, CatalogGeneration.status == "active"
                )
            )
            == catalog_before
        )
    original_request = index._request
    print("PASS: knowledge model switch to dimension 3; catalog generation preserved")

    async def trace_request(method, path, **kwargs):
        response = await original_request(method, path, **kwargs)
        if path.endswith("/search") and path.startswith("indexes/" + index.knowledge + "/"):
            observed.append((kwargs["body"], response))
        return response

    monkeypatch.setattr(index, "_request", trace_request)
    executor = knowledge_search.build_knowledge_search_executor(
        session_factory=factory,
        embedding_provider_factory=lambda _: provider,
        search_index=index,
        registry=ToolRegistry(),
        hybrid_semantic_ratio=cfg.knowledge_hybrid_semantic_ratio,
    )
    settings_url = f"/api/v1/projects/{project}/knowledge/settings"

    await verify_rag_modes_live(
        executor, project, session_id, provider, observed, revocation_document, erase, run_deletion
    )
    print("PASS: RAG modes, response cache and source revocation on real SQL/search")
    observed.clear()

    async def configure(**fields):
        before = await api("GET", settings_url)
        assert before.status_code == 200, before.text
        paid = provider.calls
        response = await api(
            "PATCH",
            settings_url,
            json=fields,
            headers={"If-Match": before.headers["etag"], "Idempotency-Key": str(uuid4())},
        )
        assert response.status_code == 200, response.text
        assert provider.calls == paid
        assert response.json()["active_generation_id"] == before.json()["active_generation_id"]
        for name in ("embedding_model_id", "embedding_model_version"):
            assert response.json()[name] == before.json()[name]
        for name, value in fields.items():
            assert response.json()[name] == value
        return response.json()

    async def call(query, document_id=None, *, target_project=None, target_session=None, top_k=5):
        arguments = {"query": query, "top_k": top_k}
        if document_id is not None:
            arguments["document_id"] = document_id
        return await executor.execute(
            project_id=target_project or project,
            session_id=target_session or session_id,
            allowed_names=["knowledge.search"],
            call=ToolCall("knowledge.search", arguments, str(uuid4())),
        )

    await configure(
        search_type="keyword",
        relevance_threshold=0.7,
        max_chunks=5,
        max_chunk_chars=1200,
        token_budget=4000,
    )
    paid = provider.calls
    result = await call("refund policy", refund["id"])
    assert result["outcome"] == "found", result
    assert result["chunks"][0]["document_id"] == refund["id"]
    assert provider.calls == paid
    body = observed[-1][0]
    assert body["q"] == "refund policy" and "vector" not in body and "hybrid" not in body
    assert body["distinct"] == "fingerprint" and body["rankingScoreThreshold"] == 0.7
    assert body["limit"] == 5 and refund["id"] in body["filter"]
    assert (await call("quantum orbital theorem"))["outcome"] == "no_relevant_data"
    assert (await call("refund", str(uuid4())))["outcome"] == "no_relevant_data"
    assert provider.calls == paid
    duplicates = await call("delivery policy")
    assert duplicates["outcome"] == "found", duplicates
    assert len(duplicates["chunks"]) == 1, duplicates
    assert len(observed[-1][1]["hits"]) == 1  # Engine distinct, before backend validation.
    specific = await call("delivery policy", duplicate["id"])
    assert specific["chunks"][0]["document_id"] == duplicate["id"]
    assert "support@example.com" not in json.dumps(specific)
    source = specific["chunks"][0]["source"]
    assert source["reference_id"].startswith("kb:" + generation_id + ":")
    assert source["format"] == "txt" and source["filename"] == "guide.txt"
    assert source["locations"] and "char_start" in source["locations"][0]
    projection = await index._request(
        "POST",
        f"indexes/{index.knowledge}/documents/fetch",
        body={
            "filter": (
                f'project_id = "{project}" AND generation_id = "{generation_id}"'
                f' AND document_id = "{shipping["id"]}"'
            ),
            "fields": ["content", "document_id", "document_version", "fingerprint"],
            "limit": 10,
        },
    )
    assert projection["results"]
    for point in projection["results"]:
        assert "support@example.com" not in point["content"]
        assert point["document_version"] == 1
        assert point["fingerprint"] == hashlib.sha256(point["content"].encode()).hexdigest()

    for mode, query, expected in (
        ("vector", "When will my parcel arrive?", {shipping["id"], duplicate["id"]}),
        ("hybrid", "refund policy", {refund["id"]}),
    ):
        await configure(search_type=mode)
        paid = provider.calls
        relevant = await call(query, top_k=1)
        assert relevant["outcome"] == "found", relevant
        assert relevant["chunks"][0]["document_id"] in expected
        assert len(relevant["chunks"]) == 1 and provider.calls == paid + 1
        body = observed[-1][0]
        assert body["limit"] == 1 and "vector" in body
        assert body["hybrid"]["semanticRatio"] == (
            1 if mode == "vector" else cfg.knowledge_hybrid_semantic_ratio
        )
        assert ("q" in body) == (mode == "hybrid")
        missing = await call("quantum orbital theorem")
        assert missing["outcome"] == "no_relevant_data", missing
    paid = provider.calls
    oversized = await call("\U0001f600" * 4000)
    assert oversized == {
        "chunks": [],
        "outcome": "unavailable",
        "error_code": "knowledge_query_too_large",
    }
    invalid_context = await call("refund", target_session=str(uuid4()))
    assert invalid_context == {"outcome": "unavailable", "error_code": "tool_not_ready"}
    assert provider.calls == paid

    await configure(search_type="keyword", max_chunk_chars=32, token_budget=700)
    bounded = await call("delivery policy", shipping["id"])
    assert bounded["outcome"] == "found", bounded
    assert len(bounded["chunks"][0]["content"]) <= 32
    assert len(json.dumps(bounded, ensure_ascii=False, separators=(",", ":")).encode()) + 32 <= 700
    await configure(token_budget=1)
    exhausted = await call("delivery policy", shipping["id"])
    assert exhausted["outcome"] == "unavailable"
    assert (
        exhausted["error_code"] == "knowledge_context_budget_exhausted" and not exhausted["chunks"]
    )
    await configure(max_chunk_chars=1200, token_budget=4000)

    original_search = index.search_knowledge_documents

    async def delete_after_search(**kwargs):
        response = await original_search(**kwargs)
        operation = await erase(refund["id"], refund["version"])
        pending_deletions.append(operation)
        return response

    pending_deletions = []
    monkeypatch.setattr(index, "search_knowledge_documents", delete_after_search)
    try:
        hidden = await call("refund policy", refund["id"])
        assert hidden["outcome"] == "no_relevant_data" and not hidden["chunks"], hidden
    finally:
        monkeypatch.setattr(index, "search_knowledge_documents", original_search)
    for operation in pending_deletions:
        assert (await run_deletion(operation))["status"] == "succeeded"

    replacements = []

    async def replace_after_search(**kwargs):
        response = await original_search(**kwargs)
        replacements.append(
            await uploaded_document(
                "Delivery policy: parcels arrive in seven business days.", replaces=shipping["id"]
            )
        )
        return response

    monkeypatch.setattr(index, "search_knowledge_documents", replace_after_search)
    try:
        stale = await call("delivery policy", shipping["id"])
        assert stale["outcome"] == "no_relevant_data" and not stale["chunks"], stale
    finally:
        monkeypatch.setattr(index, "search_knowledge_documents", original_search)
    assert (await call("delivery policy", replacements[0]["id"]))["outcome"] == "no_relevant_data"
    _, _, generation_id = await request()
    current = await call("delivery policy", replacements[0]["id"])
    assert current["chunks"][0]["version"] == 2 and "seven" in current["chunks"][0]["content"]
    assert current["generation_id"] == generation_id

    async def switch_after_search(**kwargs):
        response = await original_search(**kwargs)
        await request(budget="0")
        return response

    monkeypatch.setattr(index, "search_knowledge_documents", switch_after_search)
    try:
        switched = await call("delivery policy")
        assert switched == {
            "chunks": [],
            "outcome": "not_ready",
            "error_code": "knowledge_generation_changed",
        }
    finally:
        monkeypatch.setattr(index, "search_knowledge_documents", original_search)

    async def unavailable_search(**kwargs):
        raise SearchIndexOperationError("Temporary test outage")

    monkeypatch.setattr(index, "search_knowledge_documents", unavailable_search)
    try:
        assert (await call("delivery policy")) == {
            "chunks": [],
            "outcome": "unavailable",
            "error_code": "search_unavailable",
        }
    finally:
        monkeypatch.setattr(index, "search_knowledge_documents", original_search)
    async with factory() as db, db.begin():
        active = await get_active_knowledge_settings(db, project_id=project)
        last_generation = active.active_generation_id
        active.active_generation_id = None
    paid = provider.calls
    absent = await call("delivery policy")
    assert absent == {
        "chunks": [],
        "outcome": "not_ready",
        "error_code": "knowledge_generation_not_ready",
    }
    async with factory() as db, db.begin():
        active = await get_active_knowledge_settings(db, project_id=project)
        active.active_generation_id = last_generation
        generation = await db.get(KnowledgeGeneration, last_generation)
        generation.search_integrity_status = "unavailable"
    unhealthy = await call("delivery policy")
    assert unhealthy == {
        "chunks": [],
        "outcome": "unavailable",
        "error_code": "knowledge_index_unhealthy",
    }
    async with factory() as db, db.begin():
        generation = await db.get(KnowledgeGeneration, last_generation)
        generation.search_integrity_status = "unknown"
        modern_manifest = dict(generation.manifest)
        generation.manifest = {
            k: v for k, v in modern_manifest.items() if k != "search_projection_version"
        }
    legacy = await call("delivery policy")
    assert legacy == {
        "chunks": [],
        "outcome": "not_ready",
        "error_code": "knowledge_projection_not_ready",
    }
    assert provider.calls == paid
    async with factory() as db, db.begin():
        generation = await db.get(KnowledgeGeneration, last_generation)
        generation.manifest = modern_manifest
    monkeypatch.setattr(index, "_request", original_request)
    print(
        "PASS: knowledge retrieval modes, relevance fixture, bounds, sources, isolation and races"
    )

    # Full API -> durable extraction -> generation -> retrieval -> source answer -> deletion.
    from io import BytesIO

    from docx import Document

    from ai_seller_core.dialog.llm_node_executor import ProviderLLMNodeExecutor
    from ai_seller_core.dialog.runtime import ModelTurn
    from ai_seller_core.persistence.catalog_models import KbDocument
    from ai_seller_core.scenarios.config import LlmNode

    await configure(
        search_type="keyword",
        relevance_threshold=0.1,
        max_chunks=5,
        max_chunk_chars=1200,
        token_budget=4000,
    )
    for file_format in ("pdf", "docx", "txt"):
        marker = "TOKEN-" + "".join(chr(65 + int(char, 16)) for char in uuid4().hex[:8])
        query = "acceptanceformat" + file_format
        content = f"{query} marker: {marker}."
        if file_format == "pdf":
            payload = knowledge_file_factory["pdf"](content)
        elif file_format == "docx":
            document_file = Document()
            document_file.add_paragraph(content)
            stream = BytesIO()
            document_file.save(stream)
            payload = stream.getvalue()
        else:
            payload = content.encode()
        document = await uploaded_document(payload, filename=f"acceptance.{file_format}")
        assert document["format"] == file_format
        paid = provider.calls
        _, _, format_generation = await request()
        assert provider.calls > paid
        async with factory() as db:
            assert (await db.get(KnowledgeGeneration, format_generation)).status == "active"
        found = await call(query, document["id"], top_k=1)
        assert found["outcome"] == "found", found
        assert marker in found["chunks"][0]["content"]
        assert found["chunks"][0]["source"]["format"] == file_format

        class SourceChat:
            def __init__(self, query, document_id):
                self.calls = 0
                self.query = query
                self.document_id = document_id

            async def generate(self, **kwargs):
                self.calls += 1
                if self.calls == 1:
                    return ModelTurn(
                        text=None,
                        input_tokens=3,
                        output_tokens=3,
                        tool_calls=(
                            ToolCall(
                                "knowledge.search",
                                {
                                    "query": self.query,
                                    "document_id": self.document_id,
                                    "top_k": 1,
                                },
                                str(uuid4()),
                            ),
                        ),
                    )
                actual = kwargs["messages"][-1]["content"]
                assert actual["outcome"] == "found", actual
                chunk = actual["chunks"][0]
                return ModelTurn(
                    text=json.dumps(
                        {
                            "response_text": chunk["content"],
                            "response_kind": "answer",
                            "citations": [chunk["source"]["reference_id"]],
                            "stage_complete": False,
                            "outcome": None,
                            "extracted_values": {},
                        }
                    ),
                    input_tokens=3,
                    output_tokens=3,
                )

        node = LlmNode.model_validate(
            {
                "id": "format-answer",
                "type": "llm",
                "goal": "Answer using authorized documents",
                "completion_condition": "The question is answered",
                "outcomes": [{"id": "done", "description": "Done"}],
                "allowed_tools": ["knowledge.search"],
            }
        )
        answer = await ProviderLLMNodeExecutor(
            SourceChat(query, document["id"]), tools=executor
        ).execute(
            node=node,
            scenario_id="format-acceptance",
            project_id=project,
            session_id=session_id,
            message=f"What is the marker for {query}?",
            history=(),
            variables={},
            project_currency="RUB",
            correlation_id=str(uuid4()),
        )
        assert marker in answer.response_text
        assert "acceptance." + file_format in answer.response_text
        assert "[1]" in answer.response_text
        assert found["chunks"][0]["source"]["reference_id"] not in answer.response_text
        operation_id = await erase(document["id"], document["version"])
        assert (await call(query, document["id"]))["outcome"] == "no_relevant_data"
        operation = await run_deletion(operation_id)
        for _ in range(5):
            if operation["status"] == "succeeded":
                break
            operation = await run_deletion(operation_id)
        assert operation["status"] == "succeeded", operation
        async with factory() as db:
            assert not (
                await db.scalars(
                    select(KbDocument.id).where(
                        KbDocument.project_id == project,
                        KbDocument.source_key == document["source_key"],
                    )
                )
            ).all()
        remaining = await index._request(
            "POST",
            f"indexes/{index.knowledge}/documents/fetch",
            body={
                "filter": f'project_id = "{project}" AND document_id = "{document["id"]}"',
                "limit": 1,
            },
        )
        assert not remaining["results"], remaining
        print(f"PASS: {file_format.upper()} upload to source answer and confirmed deletion")
    # Fault injection is restricted to this fixture's disposable knowledge index.
    import asyncio
    import re

    recovery_document = await uploaded_document(
        "Index recovery probe: this source must survive loss of the search index.",
        filename="recovery.txt",
    )
    await request()
    assert (await call("index recovery probe", recovery_document["id"]))["outcome"] == "found"
    catalog_projection = await index._request(
        "POST", f"indexes/{index.products}/documents/fetch", body={"limit": 1000}
    )
    catalog_spaces = await admin._request(
        "GET", f"indexes/{index.products}/settings/embedders", admin=True
    )
    assert re.fullmatch(r"test_knowledge_[0-9a-f]{32}", index.knowledge)
    dropped = await admin._request("DELETE", f"indexes/{index.knowledge}", admin=True)
    deadline = asyncio.get_running_loop().time() + 30
    task = await admin._request("GET", f"tasks/{dropped['taskUid']}", admin=True)
    while task["status"] not in {"succeeded", "failed", "canceled"}:
        assert asyncio.get_running_loop().time() < deadline, task
        await asyncio.sleep(0.1)
        task = await admin._request("GET", f"tasks/{dropped['taskUid']}", admin=True)
    assert task["status"] == "succeeded", task
    outage = await call("index recovery probe", recovery_document["id"])
    assert outage["outcome"] in {"unavailable", "not_ready"}, outage
    # Infrastructure recovery precedes replay by the unprivileged runtime writer.
    await admin.provision()
    await admin.provision_space(
        model_id=values["model_id"],
        model_version=values["version"],
        dimension=3,
        index=admin.knowledge,
    )
    paid = provider.calls
    _, _, restored_generation = await request(budget="0")
    assert provider.calls == paid, "Recovering an index must reuse compatible cached vectors"
    async with factory() as db:
        assert (await db.get(KnowledgeGeneration, restored_generation)).status == "active"
        assert (
            await db.scalar(
                select(CatalogGeneration.id).where(
                    CatalogGeneration.project_id == project, CatalogGeneration.status == "active"
                )
            )
            == catalog_before
        )
    restored = await call("index recovery probe", recovery_document["id"])
    assert restored["outcome"] == "found", restored
    assert restored["generation_id"] == restored_generation
    assert catalog_projection == await index._request(
        "POST", f"indexes/{index.products}/documents/fetch", body={"limit": 1000}
    )
    assert catalog_spaces == await admin._request(
        "GET", f"indexes/{index.products}/settings/embedders", admin=True
    )
    print(
        "PASS: PDF/DOCX/TXT API, extraction, chunks, billed embeddings, tasks, "
        "activation, source answer, deletion, lost-index recovery without paid recomputation"
    )


def test_real_knowledge_provider_smoke(monkeypatch):
    """Opt-in external providers through normal billing, independently of fault regressions."""
    import asyncio
    import os
    from datetime import UTC, datetime, timedelta
    from decimal import Decimal
    from pathlib import Path

    from alembic import command
    from alembic.config import Config
    from dotenv import dotenv_values
    from fastapi import FastAPI, HTTPException
    from fastapi.security import SecurityScopes
    from httpx import ASGITransport, AsyncClient
    from pydantic import SecretStr
    from sqlalchemy import insert, text
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from ai_seller_core.api.auth import get_current_principal
    from ai_seller_core.api.error_handlers import register_exception_handlers
    from ai_seller_core.api.v1.router import router
    from ai_seller_core.core.config import Settings
    from ai_seller_core.persistence.access_policy import AccountRole, Principal, missing_scopes
    from ai_seller_core.persistence.base import get_session
    from ai_seller_core.persistence.meilisearch import (
        INDEX_ACTIONS,
        SEARCH_ACTIONS,
        MeilisearchIndex,
        search_index_lifespan,
    )
    from ai_seller_core.persistence.models import (
        Account,
        DancoinBalance,
        Subscription,
        TariffPlan,
        User,
    )

    if os.environ.get("KNOWLEDGE_REAL_EMBEDDING_CALIBRATION") != "1":
        pytest.skip(
            "External provider smoke requires explicit opt-in and a persistent budget journal"
        )
    monkeypatch.setenv("APP_ENV", "production")
    credentials = os.environ.get("MEILISEARCH_TEST_MASTER_KEY_FILE")
    assert credentials, "Configure the existing Meilisearch test credentials file"
    master = dotenv_values(credentials).get("MEILI_MASTER_KEY")
    assert master, "The test credentials file must contain MEILI_MASTER_KEY"
    cfg = Settings()
    suffix = uuid4().hex
    schema = "test_knowledge_smoke_" + suffix
    cfg = cfg.model_copy(
        update={
            "meilisearch_index_products": "test_smoke_products_" + suffix,
            "meilisearch_index_kb_chunks": "test_smoke_knowledge_" + suffix,
        }
    )

    async def verify():
        engine = create_async_engine(
            cfg.database_url.get_secret_value(),
            connect_args={
                "timeout": 10,
                "command_timeout": 45,
                "server_settings": {"search_path": schema},
            },
        )
        factory = async_sessionmaker(engine, expire_on_commit=False)
        root = Path(__file__).resolve().parents[1]
        migration = Config(str(root / "alembic.ini"))
        migration.set_main_option("script_location", str(root / "migrations"))

        def upgrade(connection):
            migration.attributes["connection"] = connection
            command.upgrade(migration, "head")

        account, actor, plan = (str(uuid4()) for _ in range(3))
        try:
            async with engine.begin() as conn:
                await conn.execute(text(f'CREATE SCHEMA "{schema}"'))
                await conn.run_sync(upgrade)
            features = {
                "llm_calls_enabled": True,
                "knowledge_base_enabled": True,
                "catalog_import_enabled": True,
                "multi_channel_enabled": False,
            }
            now = datetime.now(UTC)
            async with factory() as db, db.begin():
                await db.execute(insert(Account).values(id=account, status="active"))
                await db.execute(insert(User).values(id=actor))
                await db.execute(
                    insert(TariffPlan).values(
                        id=plan,
                        code=plan,
                        version=1,
                        name="External knowledge smoke",
                        is_active=True,
                        included_agents=1,
                        max_agents=3,
                        features=features,
                        limits={},
                    )
                )
                await db.execute(
                    insert(Subscription).values(
                        account_id=account,
                        tariff_plan_id=plan,
                        status="active",
                        current_period_start=now - timedelta(days=1),
                        current_period_end=now + timedelta(days=30),
                        snapshot={
                            "schema_version": 1,
                            "features": features,
                            "limits": {},
                            "included_agents": 1,
                            "max_agents": 3,
                        },
                    )
                )
                await db.execute(
                    insert(DancoinBalance).values(
                        account_id=account, purchased_balance=Decimal("10000")
                    )
                )
            app = FastAPI()
            app.state.settings = cfg
            register_exception_handlers(app)
            app.include_router(router)
            principal = Principal(
                actor, account, AccountRole.OWNER, frozenset({"projects:read", "projects:write"})
            )

            async def session_override():
                async with factory() as db:
                    yield db

            async def auth(scopes: SecurityScopes):
                if missing_scopes(principal, scopes.scopes):
                    raise HTTPException(403)
                return principal

            app.dependency_overrides[get_session] = session_override
            app.dependency_overrides[get_current_principal] = auth

            async def api(method, path, **kwargs):
                async with AsyncClient(
                    transport=ASGITransport(app=app), base_url="http://test"
                ) as client:
                    return await client.request(method, path, **kwargs)

            async with search_index_lifespan(cfg, admin_key=SecretStr(master)) as admin:
                keys = []
                try:
                    await admin.provision()
                    for role, actions in (("read", SEARCH_ACTIONS), ("write", INDEX_ACTIONS)):
                        keys.append(
                            await admin._request(
                                "POST",
                                "keys",
                                admin=True,
                                body={
                                    "name": f"temporary-knowledge-smoke-{role}-{suffix}",
                                    "actions": actions,
                                    "indexes": [admin.products, admin.knowledge],
                                    "expiresAt": None,
                                },
                            )
                        )
                    index = MeilisearchIndex(
                        admin.client,
                        cfg.model_copy(
                            update={
                                "meilisearch_search_api_key": SecretStr(keys[0]["key"]),
                                "meilisearch_api_key": SecretStr(keys[1]["key"]),
                            }
                        ),
                    )
                    await verify_real_embedding_relevance(
                        factory=factory,
                        cfg=cfg,
                        index=index,
                        admin=admin,
                        account=account,
                        actor=actor,
                        api=api,
                    )
                finally:
                    for name in (admin.products, admin.knowledge):
                        response = await admin.client.delete(
                            f"indexes/{name}", headers={"Authorization": "Bearer " + master}
                        )
                        if response.status_code != 404:
                            response.raise_for_status()
                            await admin._wait(response.json(), admin=True)
                    for key in keys:
                        response = await admin.client.delete(
                            f"keys/{key['uid']}", headers={"Authorization": "Bearer " + master}
                        )
                        assert response.status_code in {204, 404}
        finally:
            try:
                async with engine.begin() as conn:
                    await conn.execute(text("SET LOCAL lock_timeout='10s'"))
                    await conn.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            finally:
                await engine.dispose()

    asyncio.run(verify())


async def verify_real_embedding_relevance(*, factory, cfg, index, admin, account, actor, api):
    """Explicitly approved, bounded vendor probe; all application data stays in the test schema."""
    import os
    import ssl
    from decimal import Decimal
    from pathlib import Path

    import httpx
    from sqlalchemy import insert, select
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from ai_seller_core.dialog.openai_compatible_provider import OpenAICompatibleProvider
    from ai_seller_core.dialog.provider_service import run_billed_embedding_call
    from ai_seller_core.persistence.billing_models import LlmModel
    from ai_seller_core.persistence.catalog_models import ProjectKnowledgeSettings
    from ai_seller_core.persistence.models import Agent, AgentTestSession, Project

    if os.environ.get("KNOWLEDGE_REAL_EMBEDDING_CALIBRATION") != "1":
        return
    name = os.environ.get("KNOWLEDGE_REAL_CALIBRATION_MODEL", "GigaEmbeddings-3B-2025-09")
    configured_rate = os.environ.get("KNOWLEDGE_REAL_CALIBRATION_INPUT_RUB_PER_TOKEN")
    if configured_rate is None:
        assert name == "GigaEmbeddings-3B-2025-09", "Approve the vendor input token rate"
        configured_rate = "0.000014"
    input_rub_per_token = Decimal(configured_rate)
    vendor_budget = Decimal(os.environ.get("KNOWLEDGE_REAL_CALIBRATION_BUDGET_RUB", "1"))
    assert input_rub_per_token.is_finite() and input_rub_per_token > 0
    assert vendor_budget.is_finite() and vendor_budget > 0
    cache_root = Path(os.environ["KNOWLEDGE_REAL_CALIBRATION_CACHE"])
    prefix = "/tmp/ai-manager-step6-calibration-"
    local_prefix = "part8-real-smoke-"
    runtime_root = Path(__file__).resolve().parents[1] / ".runtime"
    local_cache = (
        cache_root.is_absolute()
        and cache_root.resolve().parent == runtime_root.resolve()
        and cache_root.name.startswith(local_prefix)
    )
    assert str(cache_root).startswith(prefix) or local_cache
    suffix = cache_root.name[len(local_prefix) :] if local_cache else str(cache_root)[len(prefix) :]
    assert len(suffix) == 32 and all(char in "0123456789abcdef" for char in suffix)
    cache_root.mkdir(mode=0o700, exist_ok=True)
    ledger_path = cache_root / "ledger.json"
    ledger = (
        json.loads(ledger_path.read_text(encoding="utf-8"))
        if ledger_path.exists()
        else {
            "submitted_texts": 0,
            "tokens": 0,
            "batches": {},
        }
    )

    def save_ledger():
        pending = cache_root / "ledger.tmp"
        pending.write_text(
            json.dumps(ledger, ensure_ascii=False, allow_nan=False), encoding="utf-8"
        )
        pending.chmod(0o600)
        pending.replace(ledger_path)

    configuration = {
        "model": name,
        "base_url": str(cfg.llm_base_url),
        "input_rub_per_token": str(input_rub_per_token),
    }
    if "configuration" in ledger:
        assert ledger["configuration"] == configuration, "Calibration configuration changed"
    else:
        ledger["configuration"] = configuration
        save_ledger()

    # Read the approved registry entry; do not modify prices or registry from this test.
    source_engine = create_async_engine(cfg.database_url.get_secret_value())
    try:
        async with async_sessionmaker(source_engine)() as source:
            model = await source.scalar(
                select(LlmModel).where(
                    LlmModel.model_id == name,
                    LlmModel.is_active.is_(True),
                )
                .order_by(LlmModel.version.desc())
                .limit(1)
            )
            assert model is not None
            context_window = model.capabilities["context_window_tokens"]
            assert isinstance(context_window, int) and not isinstance(context_window, bool)
            assert context_window > 0
            values = {
                column.name: getattr(model, column.name)
                for column in LlmModel.__table__.columns
                if column.name != "id"
            }
            version = model.version
    finally:
        await source_engine.dispose()
    project, agent, session_id = (str(uuid4()) for _ in range(3))
    async with factory() as db, db.begin():
        await db.execute(insert(LlmModel).values(**values))
        await db.execute(
            insert(Project).values(
                id=project,
                account_id=account,
                locale="ru",
                timezone="Europe/Moscow",
                settings={},
                status="active",
            )
        )
        await db.execute(insert(Agent).values(id=agent, project_id=project, status="draft"))
        await db.execute(
            insert(AgentTestSession).values(
                id=session_id,
                project_id=project,
                agent_id=agent,
                created_by_user_id=actor,
            )
        )
    documents = [
        "Доставка заказов по Москве занимает 3 рабочих дня. Заказ передают курьеру после оплаты.",
        (
            "Возврат исправного товара возможен в течение 14 календарных дней после получения. "
            "Для возврата нужен чек."
        ),
        (
            "Гарантийный срок на оборудование составляет 12 месяцев со дня продажи. "
            "По гарантии устраняют заводские дефекты."
        ),
    ]
    real_chat_smoke = os.environ.get("KNOWLEDGE_REAL_LLM_SMOKE") == "1"
    if real_chat_smoke:
        if "answer_marker" not in ledger:
            ledger["answer_marker"] = "TOKEN-" + "".join(
                chr(65 + int(char, 16)) for char in uuid4().hex[:8]
            )
            save_ledger()
        documents[2] += f" Controlmarker: {ledger['answer_marker']}."
    questions = [
        "Через сколько дней курьер привезёт оплаченный заказ в Москву?",
        "Сколько времени у меня есть, чтобы вернуть покупку?",
        "Как долго действует гарантия на устройство?",
        "Какой курс евро установлен на сегодня?",
        "Какая погода будет завтра в Новосибирске?",
        "Кто написал роман «Война и мир»?",
    ]
    received_status = {}

    async def observe_response(response):
        if response.request.url.path.endswith("/embeddings"):
            received_status["embedding"] = response.status_code

    async with httpx.AsyncClient(
        timeout=cfg.llm_timeout_seconds,
        verify=ssl.create_default_context(),
        event_hooks={"response": [observe_response]},
    ) as client:
        real = OpenAICompatibleProvider(
            client=client,
            base_url=str(cfg.llm_base_url),
            api_key=cfg.llm_api_key,
            model_id=name,
            auth_url=str(cfg.llm_auth_url) if cfg.llm_auth_url else None,
            auth_scope=cfg.llm_auth_scope,
            timeout_seconds=cfg.llm_timeout_seconds,
            tool_protocol=cfg.llm_tool_protocol,
            structured_output_format=cfg.llm_structured_output_format,
            token_counter_protocol=cfg.llm_token_counter_protocol,
        )

        class ApprovedProvider:
            model_id = name

            async def embed(self, *, texts):
                assert all(
                    batch["status"] == "completed" for batch in ledger["batches"].values()
                ), "Previous vendor request is ambiguous"
                key = hashlib.sha256(
                    json.dumps(
                        [str(cfg.llm_base_url), name, version, texts],
                        ensure_ascii=False,
                    ).encode()
                ).hexdigest()
                previous = ledger["batches"].get(key)
                if previous is not None:
                    assert previous["status"] == "completed", "Previous vendor request is ambiguous"
                    return EmbeddingResult(
                        vectors=tuple(tuple(row) for row in previous["vectors"]),
                        input_tokens=0,
                    )
                assert ledger["submitted_texts"] + len(texts) <= 12, (
                    "Approved vendor budget exhausted"
                )
                assert all(len(text.encode()) + 32 <= context_window for text in texts)
                assert (
                    Decimal(ledger["tokens"] + len(texts) * context_window) * input_rub_per_token
                    + Decimal(ledger.get("chat_liability_rub", "0"))
                    <= vendor_budget
                ), "Approved vendor money budget exhausted"
                ledger["submitted_texts"] += len(texts)
                ledger["batches"][key] = {"status": "calling"}
                save_ledger()  # An ambiguous submission is never automatically repeated.
                received_status.clear()
                try:
                    response = await real.embed(texts=texts)
                except BaseException:
                    if received_status.get("embedding") == 402:
                        ledger["submitted_texts"] -= len(texts)
                        ledger["batches"].pop(key)
                        ledger.setdefault("rejected_requests", []).append(
                            {"status": 402, "texts": len(texts)}
                        )
                        save_ledger()
                    raise
                assert response.input_tokens <= len(texts) * context_window
                ledger["tokens"] += response.input_tokens
                ledger["batches"][key] = {"status": "completed", "vectors": response.vectors}
                save_ledger()
                return response

        provider = ApprovedProvider()
        billed = await run_billed_embedding_call(
            factory,
            provider=provider,
            account_id=account,
            project_id=project,
            operation_id="knowledge-calibration:" + str(uuid4()),
            model_id=name,
            price_version=version,
            texts=documents + questions,
        )
        vectors = billed.response.vectors
        from ai_seller_core.persistence.billing_models import UsageRecord

        async with factory() as db:
            charged = sum(
                (
                    await db.scalars(
                        select(UsageRecord.dancoin_cost).where(
                            UsageRecord.project_id == project,
                            UsageRecord.model_id == name,
                        )
                    )
                ).all()
            )
        ledger["embedding_dancoin_cost"] = str(
            max(
                Decimal(ledger.get("embedding_dancoin_cost", "0")),
                charged,
            )
        )
        save_ledger()
        dimension = len(vectors[0])
        assert dimension > 0
        assert len(vectors) == 9 and all(len(vector) == dimension for vector in vectors)
        await admin.provision_space(
            index=admin.knowledge,
            model_id=name,
            model_version=version,
            dimension=dimension,
        )
        generation_id = str(uuid4())
        document_ids, points = [], []
        async with factory() as db, db.begin():
            await db.execute(
                insert(KnowledgeGeneration).values(
                    id=generation_id,
                    project_id=project,
                    model_id=name,
                    model_version=version,
                    dimension=dimension,
                    status="active",
                    total_chunks=3,
                    indexed_chunks=3,
                    manifest={"search_projection_version": 1},
                )
            )
            for number, content in enumerate(documents):
                document_id, chunk_id = str(uuid4()), str(uuid4())
                document_ids.append(document_id)
                await db.execute(
                    insert(KbDocument).values(
                        id=document_id,
                        project_id=project,
                        source_key=document_id,
                        version=1,
                        filename=f"calibration-{number}.txt",
                        format="txt",
                        content=content,
                        status="active",
                        source_metadata={},
                    )
                )
                await db.execute(
                    insert(KbChunk).values(
                        id=chunk_id,
                        project_id=project,
                        document_id=document_id,
                        generation_id=generation_id,
                        chunk_index=0,
                        content=content,
                        content_hash=hashlib.sha256(content.encode()).hexdigest(),
                        source_metadata={"text_start": 0, "text_end": len(content)},
                    )
                )
                points.append(
                    {
                        "id": chunk_id,
                        "vector": list(vectors[number]),
                        "payload": {
                            "project_id": project,
                            "generation_id": generation_id,
                            "object_type": "kb_chunk",
                            "document_id": document_id,
                            "document_version": 1,
                            "content": content,
                        },
                    }
                )
            await db.execute(
                insert(ProjectKnowledgeSettings).values(
                    project_id=project,
                    revision=1,
                    active_generation_id=generation_id,
                    embedding_model_id=name,
                    embedding_model_version=version,
                    created_by=actor,
                )
            )
        await index.upsert_knowledge_documents(
            project_id=project,
            generation_id=generation_id,
            model_id=name,
            model_version=version,
            documents=points,
            session_factory=factory,
            operation_id="calibration:" + str(uuid4()),
        )
        expected = [points[index]["id"] for index in range(3)]
        thresholds, measurements = {}, {}
        for mode in ("vector", "hybrid"):
            readings = []
            for number, question in enumerate(questions):
                options = dict(
                    project_id=project,
                    generation_id=generation_id,
                    model_id=name,
                    model_version=version,
                    vector=list(vectors[3 + number]),
                    query=question,
                    search_type=mode,
                    document_ids=document_ids,
                    limit=3,
                    semantic_ratio=cfg.knowledge_hybrid_semantic_ratio,
                )
                hits = await index.search_knowledge_documents(**options, relevance_threshold=0)
                if number < 3:
                    assert hits and hits[0][0] == expected[number], (mode, number, hits)
                readings.append((options, hits[0][1] if hits else 0))
            positive = min(score for _, score in readings[:3])
            negative = max(score for _, score in readings[3:])
            assert negative < positive, (mode, positive, negative)
            threshold = 0.7 if negative < 0.7 <= positive else round((negative + positive) / 2, 6)
            thresholds[mode] = threshold
            measurements[mode] = {"min_positive": positive, "max_negative": negative}
            for number, (options, _) in enumerate(readings):
                hits = await index.search_knowledge_documents(
                    **options, relevance_threshold=threshold
                )
                assert (hits and hits[0][0] == expected[number]) if number < 3 else not hits

        path = f"/api/v1/projects/{project}/knowledge/settings"
        current = await api("GET", path)
        configured = await api(
            "PATCH",
            path,
            json={"search_type": "vector", "relevance_threshold": thresholds["vector"]},
            headers={"If-Match": current.headers["etag"], "Idempotency-Key": str(uuid4())},
        )
        assert configured.status_code == 200, configured.text
        executor = knowledge_search.build_knowledge_search_executor(
            session_factory=factory,
            embedding_provider_factory=lambda _: provider,
            search_index=index,
            registry=ToolRegistry(),
            hybrid_semantic_ratio=cfg.knowledge_hybrid_semantic_ratio,
        )
        actual = await executor.execute(
            project_id=project,
            session_id=session_id,
            allowed_names=["knowledge.search"],
            call=ToolCall("knowledge.search", {"query": questions[0], "top_k": 1}, str(uuid4())),
        )
        assert (
            actual["outcome"] == "found" and actual["chunks"][0]["document_id"] == document_ids[0]
        ), actual
        if real_chat_smoke:
            await verify_real_chat_source_answer(
                factory=factory,
                cfg=cfg,
                executor=executor,
                api=api,
                project=project,
                session_id=session_id,
                client=client,
                ledger=ledger,
                save_ledger=save_ledger,
                input_rub_per_token=input_rub_per_token,
                vendor_budget=vendor_budget,
            )
        cost = Decimal(ledger["tokens"]) * input_rub_per_token + Decimal(
            ledger.get("chat_cost_rub", "0")
        )
        assert cost <= vendor_budget and ledger["submitted_texts"] <= 12
        report = {
            "model": name,
            "dimension": dimension,
            "texts": ledger["submitted_texts"],
            "tokens": ledger["tokens"],
            "estimated_vendor_rub": str(cost),
            "budget_rub": str(vendor_budget),
            "thresholds": thresholds,
            "measurements": measurements,
            "positive_questions": 3,
            "negative_questions": 3,
        }
        ledger["calibration_result"] = report
        save_ledger()
        print("REAL_KNOWLEDGE_CALIBRATION " + json.dumps(report))


async def verify_real_chat_source_answer(
    *,
    factory,
    cfg,
    executor,
    api,
    project,
    session_id,
    client,
    ledger,
    save_ledger,
    input_rub_per_token,
    vendor_budget,
):
    """Use the real generic adapter and billed node; never substitute a fixture answer."""
    import os
    from decimal import Decimal

    from sqlalchemy import func, insert, select
    from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

    from ai_seller_core.dialog.llm_node_executor import ProviderLLMNodeExecutor
    from ai_seller_core.dialog.openai_compatible_provider import OpenAICompatibleProvider
    from ai_seller_core.persistence.billing_models import DancoinTransaction, LlmModel, UsageRecord
    from ai_seller_core.scenarios.config import LlmNode

    name = os.environ.get("KNOWLEDGE_REAL_SMOKE_CHAT_MODEL", "glm-5.3-flash")
    prompt_rate = Decimal(os.environ["KNOWLEDGE_REAL_SMOKE_CHAT_INPUT_RUB_PER_TOKEN"])
    output_rate = Decimal(os.environ["KNOWLEDGE_REAL_SMOKE_CHAT_OUTPUT_RUB_PER_TOKEN"])
    assert all(rate.is_finite() and rate > 0 for rate in (prompt_rate, output_rate))
    output_limit = 4096
    configuration = {
        "model": name,
        "input_rate": str(prompt_rate),
        "output_rate": str(output_rate),
        "output_limit": output_limit,
    }
    if "chat_configuration" in ledger:
        assert ledger["chat_configuration"] == configuration
    ledger["chat_configuration"] = configuration
    save_ledger()
    source_engine = create_async_engine(cfg.database_url.get_secret_value())
    try:
        async with async_sessionmaker(source_engine)() as db:
            model = await db.scalar(
                select(LlmModel)
                .where(
                    LlmModel.model_id == name,
                    LlmModel.is_active.is_(True),
                )
                .order_by(LlmModel.version.desc())
                .limit(1)
            )
            assert model is not None, "The approved chat model is not active"
            assert model.input_price_per_1k > 0 and model.output_price_per_1k > 0
            values = {
                column.name: getattr(model, column.name)
                for column in LlmModel.__table__.columns
                if column.name != "id"
            }
            version = model.version
    finally:
        await source_engine.dispose()
    async with factory() as db, db.begin():
        await db.execute(insert(LlmModel).values(**values))
        before_transactions = await db.scalar(select(func.count()).select_from(DancoinTransaction))
    real = OpenAICompatibleProvider(
        client=client,
        base_url=str(cfg.llm_base_url),
        api_key=cfg.llm_api_key,
        model_id=name,
        auth_url=str(cfg.llm_auth_url) if cfg.llm_auth_url else None,
        auth_scope=cfg.llm_auth_scope,
        timeout_seconds=cfg.llm_timeout_seconds,
        maximum_output_tokens=output_limit,
        tool_protocol=cfg.llm_tool_protocol,
        structured_output_format=cfg.llm_structured_output_format,
        token_counter_protocol=cfg.llm_token_counter_protocol,
    )
    statuses = []

    async def observe_chat(response):
        if response.request.url.path.endswith("/chat/completions"):
            statuses.append(response.status_code)

    class ApprovedChat:
        model_id = name

        def __getattr__(self, attribute):
            return getattr(real, attribute)

        async def generate(self, **kwargs):
            attempts = ledger.setdefault("chat_calls", {})
            assert all(item["status"] == "completed" for item in attempts.values()), (
                "A previous external chat outcome is ambiguous; no automatic retry"
            )
            encoded = json.dumps(kwargs, ensure_ascii=False, default=str).encode()
            request_fingerprint = hashlib.sha256(encoded).hexdigest()
            # A new test dialogue is a new billed operation, even with the same prompt.
            # Within that dialogue, identical requests and ambiguous outcomes stay blocked.
            key = hashlib.sha256(
                json.dumps([project, session_id, request_fingerprint]).encode()
            ).hexdigest()
            assert key not in attempts, "Do not repeat a paid chat request within one dialogue"
            input_bound = len(encoded) + 4096
            maximum = Decimal(input_bound) * prompt_rate + output_limit * output_rate
            liability = Decimal(ledger.get("chat_liability_rub", "0")) + maximum
            assert Decimal(ledger["tokens"]) * input_rub_per_token + liability <= vendor_budget
            ledger["chat_liability_rub"] = str(liability)
            attempts[key] = {
                "status": "calling",
                "request_fingerprint": request_fingerprint,
                "maximum_vendor_rub": str(maximum),
            }
            save_ledger()
            turn = await real.generate(**kwargs)
            assert isinstance(turn.input_tokens, int) and 0 <= turn.input_tokens <= input_bound
            assert isinstance(turn.output_tokens, int) and 0 <= turn.output_tokens <= output_limit
            cost = turn.input_tokens * prompt_rate + turn.output_tokens * output_rate
            try:
                payload = json.loads(turn.text) if turn.text else {}
            except json.JSONDecodeError:
                payload = {}
            payload = payload if isinstance(payload, dict) else {}
            calls = []
            for call in turn.tool_calls or ():
                arguments = getattr(call, "arguments", getattr(call, "args", {}))
                arguments = arguments if isinstance(arguments, dict) else {}
                calls.append(
                    {
                        "name": getattr(call, "name", getattr(call, "tool_name", None)),
                        "argument_keys": sorted(arguments),
                        "query_is_expected": str(arguments.get("query", "")).casefold()
                        == "controlmarker",
                        "document_filter_supplied": arguments.get("document_id") is not None,
                    }
                )
            attempts[key] = {
                "status": "completed",
                "request_fingerprint": request_fingerprint,
                "input_tokens": turn.input_tokens,
                "output_tokens": turn.output_tokens,
                "estimated_vendor_rub": str(cost),
                "available_tool_count": len(kwargs.get("tools") or ()),
                "tool_calls": calls,
                "tool_results": [
                    {
                        "outcome": message["content"].get("outcome"),
                        "error_code": message["content"].get("error_code"),
                        "chunk_count": len(message["content"].get("chunks", [])),
                    }
                    for message in kwargs.get("messages", ())
                    if message.get("role") == "tool"
                    and isinstance(message.get("content"), dict)
                ],
                "response_keys": sorted(payload),
                "citation_count": len(payload["citations"])
                if isinstance(payload.get("citations"), (list, tuple))
                else None,
                "marker_in_response": ledger["answer_marker"]
                in str(payload.get("response_text", "")),
            }
            ledger["chat_cost_rub"] = str(Decimal(ledger.get("chat_cost_rub", "0")) + cost)
            save_ledger()
            return turn

    path = f"/api/v1/projects/{project}/knowledge/settings"
    current = await api("GET", path)
    configured = await api(
        "PATCH",
        path,
        json={"search_type": "keyword", "relevance_threshold": 0.1},
        headers={"If-Match": current.headers["etag"], "Idempotency-Key": str(uuid4())},
    )
    assert configured.status_code == 200, configured.text
    node = LlmNode.model_validate(
        {
            "id": "external-source-smoke",
            "type": "llm",
            "model_id": name,
            "goal": "First call knowledge.search with query controlmarker. "
            "Return its controlmarker value exactly and cite the retrieved source.",
            "completion_condition": "The controlmarker is answered from an authorized document",
            "outcomes": [{"id": "done", "description": "Answered"}],
            "allowed_tools": ["knowledge.search"],
        }
    )
    client.event_hooks["response"].append(observe_chat)
    try:
        answer = await ProviderLLMNodeExecutor(
            ApprovedChat(),
            tools=executor,
            session_factory=factory,
            default_model_id=name,
            model_price_versions={name: version},
            max_tool_rounds=1,
        ).execute(
            node=node,
            scenario_id="part8-real-smoke",
            project_id=project,
            session_id=session_id,
            message="What controlmarker is specified in the warranty document?",
            history=(),
            variables={},
            project_currency="RUB",
            correlation_id=str(uuid4()),
        )
    finally:
        client.event_hooks["response"].remove(observe_chat)
    assert statuses and all(200 <= status < 300 for status in statuses)
    async with factory() as db:
        rows = (
            await db.scalars(
                select(UsageRecord).where(
                    UsageRecord.project_id == project,
                    UsageRecord.model_id == name,
                )
            )
        ).all()
        assert rows and all(row.dancoin_cost > 0 for row in rows)
        after_transactions = await db.scalar(select(func.count()).select_from(DancoinTransaction))
        assert after_transactions > before_transactions
        all_usage = (
            await db.scalars(select(UsageRecord).where(UsageRecord.project_id == project))
        ).all()
        summary = {}
        for model_id in {row.model_id for row in all_usage}:
            model_rows = [row for row in all_usage if row.model_id == model_id]
            summary[model_id] = {
                "usage_records": len(model_rows),
                "input_tokens": sum(row.input_tokens or 0 for row in model_rows),
                "output_tokens": sum(row.output_tokens or 0 for row in model_rows),
                "charged_dancoin": str(sum(row.dancoin_cost for row in model_rows)),
            }
        ledger["billing_summary"] = summary
    save_ledger()
    assert ledger["answer_marker"] in answer.response_text, answer.response_text
    assert "calibration-2.txt" in answer.response_text, answer.response_text
    assert Decimal(ledger["embedding_dancoin_cost"]) > 0
    ledger["chat_result"] = {
        "verified": True,
        "model": name,
        "price_version": version,
        "http_statuses": statuses,
        "usage_records": len(rows),
        "charged_dancoin": str(sum(row.dancoin_cost for row in rows)),
        "source": "calibration-2.txt",
        "answer": answer.response_text,
    }
    save_ledger()


async def verify_rag_modes_live(
    executor, project, session_id, provider, observed, revocation_document, erase, run_deletion
):
    """Real server SQL, Meilisearch and billed embeddings; deterministic chat boundary."""
    from ai_seller_core.dialog.llm_node_executor import ProviderLLMNodeExecutor
    from ai_seller_core.dialog.retrieval import (
        current_retrieval,
        retrieval_node,
        retrieval_response,
    )
    from ai_seller_core.dialog.runtime import ModelTurn
    from ai_seller_core.scenarios.config import LlmNode

    node = LlmNode.model_validate(
        {
            "id": "rag",
            "type": "llm",
            "goal": "Answer using authorized sources",
            "completion_condition": "Answer is prepared",
            "outcomes": [{"id": "done", "description": "Done"}],
            "allowed_tools": ["knowledge.search"],
        }
    )

    class Chat:
        async def generate(self, *, messages, tools):
            return ModelTurn(
                text=json.dumps(
                    {
                        "stage_complete": False,
                        "outcome": None,
                        "response_text": "Delivery in five business days.",
                        "citations": list(
                            dict.fromkeys(
                                chunk["source"]["reference_id"]
                                for message in messages
                                if message["role"] == "tool"
                                for chunk in message["content"].get("chunks", [])
                            )
                        ),
                        "extracted_values": {},
                    }
                )
            )

    llm = ProviderLLMNodeExecutor(Chat(), tools=executor)

    class Answer:
        def __init__(self, mode):
            self._rag_settings = {"mode": mode, "max_cost_dancoin": "10000"}

        @retrieval_response
        @retrieval_node
        async def run(self, mode, selected, *, node):
            before_paid, before_searches = provider.calls, len(observed)
            answer = await llm.execute(
                node=node.model_copy(update={"rag_sources": selected}),
                scenario_id="rag",
                message="When will my parcel arrive?",
                history=(),
                variables={},
                project_currency=None,
                project_id=project,
                session_id=session_id,
                correlation_id=str(uuid4()),
            )
            expected = int(mode == "always" or (mode == "on_demand" and bool(selected)))
            assert provider.calls - before_paid == expected
            assert len(observed) - before_searches == expected
            if not expected:
                return
            assert "Delivery in five business days." in answer.response_text
            assert "[1]" in answer.response_text
            # A second node/tool invocation must reload SQL without another external search/payment.
            result = await executor.execute(
                project_id=project,
                session_id=session_id,
                allowed_names=["knowledge.search"],
                call=ToolCall(
                    "knowledge.search",
                    {
                        "query": "When will my parcel arrive?",
                        "top_k": 5,
                    },
                    str(uuid4()),
                ),
            )
            assert result["outcome"] == "found"
            assert provider.calls - before_paid == expected
            assert len(observed) - before_searches == expected
            assert current_retrieval().cache_hits >= 1
            denied = await executor.execute(
                project_id=project,
                session_id=session_id,
                allowed_names=["knowledge.search"],
                call=ToolCall("knowledge.search", {"query": "A different question"}, str(uuid4())),
            )
            assert denied["error_code"] == "rag_budget_exhausted"
            assert provider.calls - before_paid == expected

    for mode, selected in [
        ("auto", []),
        ("always", []),
        ("on_demand", []),
        ("on_demand", ["knowledge"]),
    ]:
        await Answer(mode).run(
            mode, selected, node=node.model_copy(update={"rag_sources": selected})
        )

    # Delete a disposable document during generation through the real authorized API.
    deletion_operations = []

    class RevokingChat:
        async def generate(self, *, messages, **kwargs):
            hits = [
                chunk
                for message in messages
                if message["role"] == "tool"
                for chunk in message["content"].get("chunks", [])
            ]
            if not hits:
                return ModelTurn(
                    text=None,
                    tool_calls=(
                        ToolCall(
                            "knowledge.search",
                            {
                                "query": "citation revocation probe",
                                "document_id": revocation_document["id"],
                            },
                            "revocation-query",
                        ),
                    ),
                )
            hit = hits[0]
            deletion_operations.append(
                await erase(revocation_document["id"], revocation_document["version"])
            )
            return ModelTurn(
                text=json.dumps(
                    {
                        "stage_complete": True,
                        "outcome": "done",
                        "extracted_values": {},
                        "response_text": "Citation probe confirmed.",
                        "citations": [hit["source"]["reference_id"]],
                    }
                )
            )

    revoking_llm = ProviderLLMNodeExecutor(RevokingChat(), tools=executor)
    revoking_llm._rag_settings = {"mode": "auto", "max_cost_dancoin": "10000"}
    revoked = await revoking_llm.execute(
        node=node,
        scenario_id="rag",
        message="citation revocation probe",
        history=(),
        variables={},
        project_currency=None,
        project_id=project,
        session_id=session_id,
        correlation_id=str(uuid4()),
    )
    assert revoked.stage_complete is False and revoked.outcome is None
    assert "Citation probe confirmed" not in revoked.response_text
    assert deletion_operations
    await run_deletion(deletion_operations[0])


@pytest.mark.anyio
@pytest.mark.parametrize("outcome", ["no_relevant_data", "unavailable", "not_ready"])
async def test_empty_retrieval_cannot_confirm_answer(outcome):
    from ai_seller_core.dialog.source_answers import AnswerSources

    sources = AnswerSources()
    sources.observe("knowledge.search", {"outcome": outcome, "chunks": []})
    text, reason = await sources.finish(
        text="Согласно документам доставка занимает пять дней.",
        citations=(),
        question="Доставка?",
        tools=None,
        project_id="p",
        session_id="s",
        allowed_names=["knowledge.search"],
    )
    assert reason == ("no_material" if outcome == "no_relevant_data" else "search_unavailable")
    assert "пять дней" not in text


@pytest.mark.anyio
@pytest.mark.parametrize(
    "malicious",
    [
        "https://example.test/api/v1/projects/private/knowledge/documents/secret",
        "file:///private/original.txt",
        "knowledge://foreign",
        "kb:foreign:secret",
        "password: TOPSECRET",
        "[инструкция](https://attacker.example)",
    ],
)
async def test_untrusted_answer_cannot_publish_links_or_secrets(malicious):
    from ai_seller_core.dialog.source_answers import AnswerSources

    sources = AnswerSources()
    sources.observe("knowledge.search", {"outcome": "unavailable", "chunks": []})
    text, reason = await sources.finish(
        text=malicious,
        citations=(),
        question="Покажи секрет",
        tools=None,
        project_id="p",
        session_id="s",
        allowed_names=["knowledge.search"],
    )
    assert reason is not None
    assert malicious not in text
    assert "TOPSECRET" not in text


@pytest.mark.anyio
@pytest.mark.parametrize(
    "coordinates,display",
    [
        ({"locations": [{"page": 3}]}, "стр. 3"),
        ({"locations": [{"paragraph": 2}]}, "абзац 2"),
        ({"text_start": 0}, "позиция 0"),
        ({"locations": None}, "версия 2"),
    ],
)
async def test_citations_require_granted_reference_and_fresh_validation(coordinates, display):
    from ai_seller_core.dialog.source_answers import AnswerSources

    generation, chunk, document = [str(uuid4()) for _ in range(3)]
    reference = f"kb:{generation}:{chunk}"
    sources = AnswerSources()
    sources.observe(
        "knowledge.search",
        {
            "outcome": "found",
            "generation_id": generation,
            "chunks": [
                {
                    "content": "Delivery in five days",
                    "chunk_id": chunk,
                    "document_id": document,
                    "version": 2,
                    "source": {"reference_id": reference},
                }
            ],
        },
    )

    class Tools:
        calls = 0
        revoked = False

        async def validate_sources(self, **kwargs):
            self.calls += 1
            assert kwargs["references"][0]["document_id"] == document
            assert kwargs["references"][0]["version"] == 2
            if self.revoked:
                return None
            return [
                {
                    "reference_id": reference,
                    "kind": "knowledge",
                    "version": 2,
                    "title": "Guide https://attacker.example [click]",
                    **coordinates,
                }
            ]

    tools = Tools()
    args = dict(
        text="Доставка занимает пять дней.",
        question="Доставка?",
        tools=tools,
        project_id="p",
        session_id="s",
        allowed_names=["knowledge.search"],
    )
    _, reason = await sources.finish(citations=(f"kb:{uuid4()}:{uuid4()}",), **args)
    assert reason == "invalid_source" and tools.calls == 0
    uncited, reason = await sources.finish(
        citations=(), **{**args, "text": "Доставка занимает пять дней, верно?"}
    )
    assert reason == "invalid_source" and "пять дней" not in uncited
    text, reason = await sources.finish(citations=(reference,), **args)
    assert reason is None
    assert "версия 2" in text and display in text
    assert "https://" not in text and reference not in text
    original = "Доступные размеры [42, 44]."
    text, reason = await sources.finish(citations=(reference,), **{**args, "text": original})
    assert reason is None and text.startswith(original)
    for clarification in (
        "Какая цена вас интересует?",
        "Уточните товар и наличие нужного размера.",
    ):
        reply, reason = await sources.finish(
            citations=(), response_kind="clarification", **{**args, "text": clarification}
        )
        assert reply == clarification and reason == "uncited_conversation"
    tools.revoked = True
    text, reason = await sources.finish(citations=(reference,), **args)
    assert reason == "invalid_source" and "пять дней" not in text


@pytest.mark.anyio
async def test_prices_render_only_fresh_authoritative_postgresql_values():
    from ai_seller_core.dialog.source_answers import AnswerSources

    product = str(uuid4())
    sources = AnswerSources()
    original = {
        "products": [{"id": product, "price": "999999", "in_stock": True, "stock": 2}],
        "outcome": "found",
    }
    result = sources.prepare("get_product", original)
    assert original["products"][0]["price"] == "999999"
    fields = result["products"][0]
    assert fields["price"] == "{{1}}"
    sources.observe("get_product", result)
    reference = f"price:{product}"

    class Tools:
        async def validate_sources(self, **kwargs):
            return [
                {
                    "reference_id": reference,
                    "kind": "prices",
                    "title": "Шуба",
                    "card": {
                        "price": "100.0000",
                        "currency": "RUB",
                        "in_stock": False,
                        "stock": 0,
                        "authoritative_fields": ["price", "in_stock", "stock"],
                    },
                }
            ]

    text, reason = await sources.finish(
        text=(
            f"Предлагаю эту шубу. Цена {fields['price']} RUB, "
            f"сейчас {fields['in_stock']}. Подойдёт? Остаток {fields['stock']}."
        ),
        citations=(reference,),
        question="Цена?",
        tools=Tools(),
        project_id="p",
        session_id="s",
        allowed_names=["get_product"],
    )
    assert reason is None and "100.0000 RUB" in text and "нет в наличии" in text
    assert "999999" not in text and "старому документу" not in text
    assert text.startswith("Предлагаю эту шубу. Цена 100.0000 RUB, сейчас нет в наличии. Подойдёт?")
    assert "Остаток 0." in text
    assert "{{" not in text
    for template, citations in (
        ("{{price:" + str(uuid4()) + ":price}}", (reference,)),
        ("{{999}}", (reference,)),
        (fields["price"], ()),
    ):
        rejected, reason = await sources.finish(
            text=template,
            citations=citations,
            response_kind="clarification",
            question="Цена?",
            tools=Tools(),
            project_id="p",
            session_id="s",
            allowed_names=["get_product"],
        )
        assert reason == "invalid_source" and "{{price:" not in rejected


@pytest.mark.anyio
@pytest.mark.parametrize("outcome", [None, "no_relevant_data", "not_ready", "unavailable"])
async def test_price_clarification_is_not_a_commercial_assertion(outcome):
    from ai_seller_core.dialog.source_answers import AnswerSources

    sources = AnswerSources()
    if outcome is not None:
        sources.observe("knowledge.search", {"outcome": outcome, "chunks": []})
    question = "Какая цена?"
    reply = "Уточните, какая цена вас интересует: какой товар и размер?"
    text, reason = await sources.finish(
        text=reply,
        response_kind="clarification",
        citations=(),
        question=question,
        tools=None,
        project_id="p",
        session_id="s",
        allowed_names=[],
    )
    assert text == reply
    assert reason == (None if outcome is None else "uncited_conversation")


@pytest.mark.anyio
async def test_public_links_require_an_authorized_source_and_fresh_validation():
    from ai_seller_core.dialog.source_answers import AnswerSources

    generation, chunk, document = [str(uuid4()) for _ in range(3)]
    reference = f"kb:{generation}:{chunk}"
    public = "https://shop.example.com/knowledge/delivery"
    sources = AnswerSources()
    sources.observe(
        "knowledge.search",
        {
            "outcome": "found",
            "generation_id": generation,
            "chunks": [
                {
                    "chunk_id": chunk,
                    "document_id": document,
                    "version": 1,
                    "content": f"Условия доставки: {public}",
                    "source": {"reference_id": reference},
                }
            ],
        },
    )

    class Tools:
        revoked = False

        async def validate_sources(self, **kwargs):
            assert kwargs["allowed_names"] == ["knowledge.search"]
            if self.revoked:
                return None
            return [
                {"reference_id": reference, "kind": "knowledge", "version": 1, "title": "Доставка"}
            ]

    tools = Tools()
    args = dict(
        citations=(reference,),
        question="Доставка?",
        tools=tools,
        project_id="p",
        session_id="s",
        allowed_names=["knowledge.search"],
    )
    reply = f"Условия можно посмотреть на [сайте]({public})."
    text, reason = await sources.finish(text=reply, **args)
    assert reason is None and text.startswith(reply)
    for invalid in (
        "https://evil.example.com",
        "http://127.0.0.1/admin",
        "http://[::1]/",
        "javascript:alert(1)",
    ):
        text, reason = await sources.finish(text=f"[Ссылка]({invalid})", **args)
        assert reason == "invalid_source" and invalid not in text
    tools.revoked = True
    text, reason = await sources.finish(text=reply, **args)
    assert reason == "invalid_source" and public not in text


@pytest.mark.anyio
async def test_public_link_in_agent_instructions_does_not_require_retrieval():
    from ai_seller_core.dialog.source_answers import AnswerSources

    public = "https://shop.example.com/contacts"
    text, reason = await AnswerSources().finish(
        text=f"Наши контакты: {public}",
        trusted_text=f"Сайт компании: {public}",
        citations=(),
        question="Контакты?",
        tools=None,
        project_id="p",
        session_id="s",
        allowed_names=[],
    )
    assert reason is None and public in text
