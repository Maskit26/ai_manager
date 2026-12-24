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
    provider,
    api,
    uploaded_document,
    request,
    erase,
    run_deletion,
    project,
    session_id,
    monkeypatch,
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
                vectors.append((0.0, 1.0))
            elif "delivery policy" in value or value == "when will my parcel arrive?":
                vectors.append((1.0, 0.0))
            else:
                vectors.append((-1.0, -1.0))
        return EmbeddingResult(vectors=tuple(vectors), input_tokens=3 * len(texts))

    monkeypatch.setattr(provider, "embed", semantic_provider)
    _, _, generation_id = await request()
    async with factory() as db:
        assert (await db.get(KnowledgeGeneration, generation_id)).status == "active"
    original_request = index._request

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
    assert str(cache_root).startswith(prefix)
    suffix = str(cache_root)[len(prefix) :]
    assert len(suffix) == 32 and all(char in "0123456789abcdef" for char in suffix)
    cache_root.mkdir(mode=0o700, exist_ok=True)
    ledger_path = cache_root / "ledger.json"
    ledger = (
        json.loads(ledger_path.read_text())
        if ledger_path.exists()
        else {
            "submitted_texts": 0,
            "tokens": 0,
            "batches": {},
        }
    )

    def save_ledger():
        pending = cache_root / "ledger.tmp"
        pending.write_text(json.dumps(ledger, ensure_ascii=False, allow_nan=False))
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
        cost = Decimal(ledger["tokens"]) * input_rub_per_token
        assert cost <= vendor_budget and ledger["submitted_texts"] <= 12
        print(
            "REAL_KNOWLEDGE_CALIBRATION "
            + json.dumps(
                {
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
            )
        )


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
