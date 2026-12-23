import argparse
import asyncio
import logging
import signal
import ssl
from collections.abc import Iterator
from contextlib import contextmanager
from types import FrameType
from uuid import uuid4

import httpx

from ai_seller_core.core.config import Settings, get_settings
from ai_seller_core.core.logging import configure_logging
from ai_seller_core.core.max_api import MAX_API_BASE_URL, MAX_API_TIMEOUT_SECONDS
from ai_seller_core.jobs.worker import JobHandler, Worker
from ai_seller_core.persistence.base import database_lifespan, get_session_factory
from ai_seller_core.persistence.meilisearch import search_index_lifespan
from ai_seller_core.persistence.search_index import ProjectSearchIndex

logger = logging.getLogger(__name__)

# Dialog and outbound queues stay in their existing processes.
BACKGROUND_QUEUES = (
    "catalog_upload",
    "catalog_import",
    "catalog_sync",
    "catalog_reindex",
    "knowledge_reindex",
    "knowledge_documents",
    "catalog_search",
)


async def _run_maintenance(stop_event, *, settings, session_factory, search_index):
    from ai_seller_core.jobs.catalog_upload_cleanup import run_maintenance as uploads
    from ai_seller_core.jobs.project_deletion_scheduler import run_maintenance as platform
    from ai_seller_core.jobs.search_reconciliation import run_maintenance as search_checks

    while not stop_event.is_set():
        for name, run in (
            ("catalog_uploads", lambda: uploads(session_factory, settings)),
            ("platform", lambda: platform(session_factory, settings, search_index)),
            ("search_integrity", lambda: search_checks(session_factory, search_index)),
        ):
            if stop_event.is_set():
                break
            try:
                await run()
            except Exception:
                # Maintenance failures do not terminate jobs or suppress the next attempt.
                logger.exception("Background maintenance failed", extra={"maintenance": name})
        try:
            await asyncio.wait_for(
                stop_event.wait(),
                timeout=settings.background_maintenance_interval_seconds,
            )
        except TimeoutError:
            pass


def build_handlers(
    *,
    settings: Settings,
    worker_id: str,
    max_api_client: httpx.AsyncClient,
    llm_api_client: httpx.AsyncClient,
    knowledge_search_index: ProjectSearchIndex | None = None,
) -> dict[str, JobHandler]:
    from ai_seller_core.dialog.embedding_provider import EmbeddingProvider
    from ai_seller_core.dialog.llm_node_executor import (
        LLMNodeExecutionError,
        ProviderLLMNodeExecutor,
    )
    from ai_seller_core.dialog.openai_compatible_provider import OpenAICompatibleProvider
    from ai_seller_core.dialog.resilient_provider import (
        CircuitBreaker,
        ResilientLLMProvider,
    )

    session_factory = get_session_factory()
    from ai_seller_core.jobs.catalog_upload import build_catalog_upload_handlers

    catalog_handlers = build_catalog_upload_handlers(
        session_factory=session_factory,
        settings=settings,
    )
    from ai_seller_core.jobs.knowledge_reindex import (
        build_knowledge_document_delete_handler,
        build_knowledge_document_handler,
    )

    catalog_handlers["knowledge_document_process"] = build_knowledge_document_handler(
        session_factory=session_factory, settings=settings
    )
    catalog_handlers["knowledge_document_delete"] = build_knowledge_document_delete_handler(
        session_factory=session_factory, settings=settings, search_index=knowledge_search_index
    )
    billing_session_factory = (
        session_factory if settings.app_env not in {"local", "development", "test"} else None
    )
    circuit_breakers: dict[str, CircuitBreaker] = {}
    from ai_seller_core.dialog.openai_compatible_provider import ModelCatalogCache

    model_catalog_cache = ModelCatalogCache()

    def _llm_node_executor_factory(
        release_snapshot: dict[str, object],
    ) -> ProviderLLMNodeExecutor:
        raw_model_settings = release_snapshot.get("model_settings", {})
        if not isinstance(raw_model_settings, dict):
            raise LLMNodeExecutionError("Agent model_settings must be an object")
        default_model_id = raw_model_settings.get("model_id")
        generation_settings = {
            key: value
            for key, value in raw_model_settings.items()
            if key != "model_id" and value is not None
        }

        def _provider_factory(model_id: str) -> ResilientLLMProvider:
            if settings.llm_base_url is None or settings.llm_api_key is None:
                raise LLMNodeExecutionError(
                    "LLM_BASE_URL and LLM_API_KEY must be configured to execute LLM nodes"
                )
            try:
                provider = OpenAICompatibleProvider(
                    client=llm_api_client,
                    base_url=str(settings.llm_base_url),
                    api_key=settings.llm_api_key,
                    model_id=model_id,
                    auth_url=(
                        str(settings.llm_auth_url) if settings.llm_auth_url is not None else None
                    ),
                    auth_scope=settings.llm_auth_scope,
                    timeout_seconds=settings.llm_timeout_seconds,
                    tool_protocol=settings.llm_tool_protocol,
                    structured_output_format=settings.llm_structured_output_format,
                    token_counter_protocol=settings.llm_token_counter_protocol,
                    model_settings=generation_settings,
                    maximum_output_tokens=settings.llm_max_output_tokens,
                    catalog_cache=model_catalog_cache,
                )
            except ValueError as exc:
                raise LLMNodeExecutionError("LLM REST client configuration is invalid") from exc
            circuit_breaker = circuit_breakers.get(model_id)
            if circuit_breaker is None:
                circuit_breaker = CircuitBreaker()
                circuit_breakers[model_id] = circuit_breaker
            return ResilientLLMProvider(
                provider,
                circuit_breaker=circuit_breaker,
                temporary_retries=1,
                retry_delay_seconds=0.2,
            )

        if default_model_id is not None and not isinstance(default_model_id, str):
            raise LLMNodeExecutionError("Agent default model_id must be a string")
        raw_price_versions = release_snapshot.get("model_price_versions", {})
        if not isinstance(raw_price_versions, dict) or any(
            not isinstance(model_id, str)
            or not isinstance(version, int)
            or isinstance(version, bool)
            or version <= 0
            for model_id, version in raw_price_versions.items()
        ):
            raise LLMNodeExecutionError(
                "Agent release model_price_versions must map model IDs to versions"
            )
        return ProviderLLMNodeExecutor(
            provider_factory=_provider_factory,
            default_model_id=default_model_id,
            session_factory=billing_session_factory,
            model_price_versions=raw_price_versions,
            legacy_unpinned_prices="model_price_versions" not in release_snapshot,
            model_settings=generation_settings,
            tools=(
                knowledge_search_executor_factory()
                if knowledge_search_executor_factory is not None
                else None
            ),
        )

    def _embedding_provider_factory(model_id: str) -> EmbeddingProvider:
        if settings.llm_base_url is None or settings.llm_api_key is None:
            raise LLMNodeExecutionError(
                "LLM_BASE_URL and LLM_API_KEY must be configured for embeddings"
            )
        return OpenAICompatibleProvider(
            client=llm_api_client,
            base_url=str(settings.llm_base_url),
            api_key=settings.llm_api_key,
            model_id=model_id,
            auth_url=(str(settings.llm_auth_url) if settings.llm_auth_url is not None else None),
            auth_scope=settings.llm_auth_scope,
            timeout_seconds=settings.llm_timeout_seconds,
            tool_protocol=settings.llm_tool_protocol,
            structured_output_format=settings.llm_structured_output_format,
            token_counter_protocol=settings.llm_token_counter_protocol,
            catalog_cache=model_catalog_cache,
        )

    def knowledge_search_executor_factory():
        from ai_seller_core.dialog.knowledge_search import build_knowledge_search_executor

        return build_knowledge_search_executor(
            session_factory=session_factory,
            embedding_provider_factory=_embedding_provider_factory,
            search_index=knowledge_search_index,
            hybrid_semantic_ratio=settings.knowledge_hybrid_semantic_ratio,
        )

    if settings.app_env in {"local", "development", "test"}:
        from ai_seller_core.jobs.development_handlers import (
            build_development_handlers,
        )

        logger.warning("Using development dialog runtime")
        return catalog_handlers | build_development_handlers(
            worker_id=worker_id,
            lease_seconds=settings.job_lease_seconds,
            session_factory=session_factory,
            max_api_client=max_api_client,
            llm_node_executor_factory=_llm_node_executor_factory,
        )

    from ai_seller_core.jobs.production_handlers import build_production_handlers

    return catalog_handlers | build_production_handlers(
        worker_id=worker_id,
        lease_seconds=settings.job_lease_seconds,
        max_api_client=max_api_client,
        session_factory=session_factory,
        llm_node_executor_factory=_llm_node_executor_factory,
        embedding_provider_factory=_embedding_provider_factory,
        knowledge_search_index=knowledge_search_index,
    )


@contextmanager
def _shutdown_signals(stop_event: asyncio.Event) -> Iterator[None]:
    loop = asyncio.get_running_loop()
    previous_handlers: dict[signal.Signals, signal.Handlers] = {}
    shutdown_signals = [signal.SIGINT, signal.SIGTERM]
    if hasattr(signal, "SIGBREAK"):
        shutdown_signals.append(signal.SIGBREAK)

    def request_shutdown(_signum: int, _frame: FrameType | None) -> None:
        loop.call_soon_threadsafe(stop_event.set)

    for signum in shutdown_signals:
        previous_handlers[signum] = signal.getsignal(signum)
        signal.signal(signum, request_shutdown)

    try:
        yield
    finally:
        for signum, previous_handler in previous_handlers.items():
            signal.signal(signum, previous_handler)


async def _run_worker(
    *,
    queue: str,
    worker_id: str | None,
    settings: Settings,
    background: bool = False,
) -> None:
    stop_event = asyncio.Event()

    with _shutdown_signals(stop_event):
        async with database_lifespan(settings):
            async with (
                httpx.AsyncClient(
                    base_url=MAX_API_BASE_URL,
                    timeout=MAX_API_TIMEOUT_SECONDS,
                ) as max_api_client,
                httpx.AsyncClient(
                    timeout=settings.llm_timeout_seconds, verify=ssl.create_default_context()
                ) as llm_api_client,
                search_index_lifespan(settings) as knowledge_search_index,
            ):
                effective_worker_id = worker_id or f"{queue}-{uuid4().hex}"
                count = settings.background_worker_concurrency if background else 1
                workers = []
                for slot in range(count):
                    identity = (
                        f"{effective_worker_id}-{slot}" if background else effective_worker_id
                    )
                    workers.append(
                        Worker(
                            queue=queue,
                            queues=BACKGROUND_QUEUES if background else None,
                            handlers=build_handlers(
                                settings=settings,
                                worker_id=identity,
                                max_api_client=max_api_client,
                                llm_api_client=llm_api_client,
                                knowledge_search_index=knowledge_search_index,
                            ),
                            worker_id=identity,
                            settings=settings,
                            session_factory=get_session_factory(),
                        )
                    )
                async with asyncio.TaskGroup() as group:
                    for worker in workers:
                        group.create_task(worker.run(stop_event))
                    if background:
                        group.create_task(
                            _run_maintenance(
                                stop_event,
                                settings=settings,
                                session_factory=get_session_factory(),
                                search_index=knowledge_search_index,
                            )
                        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Run the AI Seller background worker.")
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument("--queue", default="inbound_dialog")
    mode.add_argument(
        "--background", action="store_true", help="Run shared background queues and maintenance"
    )
    parser.add_argument("--worker-id")
    args = parser.parse_args()
    try:
        settings = get_settings()
    except Exception:
        configure_logging("worker")
        logger.exception("Worker configuration failed", extra={"queue": args.queue})
        raise

    configure_logging("worker", settings)
    try:
        asyncio.run(
            _run_worker(
                queue="background" if args.background else args.queue,
                worker_id=args.worker_id,
                settings=settings,
                background=args.background,
            )
        )
    except Exception:
        logger.exception("Worker startup or runtime failed", extra={"queue": args.queue})
        raise
