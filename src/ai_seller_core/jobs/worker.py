import asyncio
import logging
import socket
from collections.abc import Awaitable, Callable
from contextlib import suppress
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.core.config import Settings, get_settings
from ai_seller_core.dialog.settings import DialogSettingsV1
from ai_seller_core.jobs.context import JobExecution, job_execution
from ai_seller_core.jobs.repository import claim_job
from ai_seller_core.jobs.retry import retry_delay_seconds
from ai_seller_core.persistence.application_models import Escalation
from ai_seller_core.persistence.base import SessionFactory
from ai_seller_core.persistence.dialog_settings_service import get_active_dialog_settings
from ai_seller_core.persistence.escalation_service import handoff_dialog_to_operator
from ai_seller_core.persistence.models import (
    AgentRelease,
    AgentTestChatEvent,
    AgentTestSession,
    BackgroundJob,
    ChatMessage,
    DialogSession,
    InboxEvent,
    OutboxMessage,
    Project,
)

logger = logging.getLogger(__name__)
JobHandler = Callable[[dict[str, Any]], Awaitable[None]]


class Worker:
    def __init__(
        self,
        *,
        queue: str,
        handlers: dict[str, JobHandler],
        worker_id: str | None = None,
        settings: Settings | None = None,
        session_factory: Callable[[], AsyncSession] | None = None,
        queues: tuple[str, ...] | None = None,
    ) -> None:
        self.queue = queue
        self.queues = queues if queues is not None else (queue,)
        if (
            not self.queues
            or any(not q for q in self.queues)
            or len(set(self.queues)) != len(self.queues)
        ):
            raise ValueError("Worker queues must be nonempty and unique")
        self._queue_index = 0
        self.handlers = dict(handlers)
        self.worker_id = worker_id or f"{socket.gethostname()}-{queue}"
        self.settings = settings or get_settings()
        self.session_factory = session_factory or SessionFactory

    async def run(self, stop_event: asyncio.Event) -> None:
        logger.info(
            "Worker started",
            extra={"queue": self.queue, "worker_id": self.worker_id},
        )
        try:
            if not self.handlers:
                logger.warning(
                    "Worker has no registered job handlers and will remain idle",
                    extra={"queue": self.queue, "worker_id": self.worker_id},
                )
                await stop_event.wait()
                return

            while not stop_event.is_set():
                job = await self._claim()
                if job is None:
                    try:
                        await asyncio.wait_for(
                            stop_event.wait(),
                            timeout=self.settings.job_poll_interval_seconds,
                        )
                    except TimeoutError:
                        continue
                    break
                await self._execute(job)
        finally:
            logger.info(
                "Worker stopped",
                extra={"queue": self.queue, "worker_id": self.worker_id},
            )

    async def _claim(self) -> BackgroundJob | None:
        async with self.session_factory() as session, session.begin():
            job = await claim_job(
                session,
                queue=(self.queues[self._queue_index :] + self.queues[: self._queue_index])
                if len(self.queues) > 1
                else self.queues[0],
                worker_id=self.worker_id,
                lease_seconds=self.settings.job_lease_seconds,
            )
            if job is not None:
                if len(self.queues) > 1:
                    self._queue_index = (self.queues.index(job.queue) + 1) % len(self.queues)
                await self._record_test_chat_operation_event(
                    session,
                    job,
                    status="processing",
                )
            return job

    @staticmethod
    async def _record_test_chat_operation_event(
        session: AsyncSession,
        job: BackgroundJob,
        *,
        status: str,
    ) -> None:
        if not job.kind.startswith("process_agent_test_chat_"):
            return
        test_session_id = job.payload.get("test_session_id")
        if not isinstance(test_session_id, str):
            return
        session_exists = await session.scalar(
            select(AgentTestSession.id).where(
                AgentTestSession.id == test_session_id,
            )
        )
        if session_exists is None:
            return
        session.add(
            AgentTestChatEvent(
                test_session_id=test_session_id,
                event_type="test.operation.updated",
                operation_id=job.id,
                status=status,
                error_code="operation_failed" if status == "failed" else None,
            )
        )

    async def _execute(self, job: BackgroundJob) -> None:
        handler = self.handlers.get(job.kind)
        task = None
        try:
            if job.payload.get("project_id") != job.project_id:
                raise ValueError("Job payload project_id does not match the job project_id")
            if handler is None:
                raise LookupError(f"No handler registered for job kind {job.kind!r}")
            token = job_execution.set(JobExecution(job.id, self.worker_id, job.attempts))
            try:
                task = asyncio.create_task(handler(job.payload))
            finally:
                job_execution.reset(token)
            heartbeat_interval = max(1.0, self.settings.job_lease_seconds / 3)
            while not task.done():
                try:
                    await asyncio.wait_for(asyncio.shield(task), timeout=heartbeat_interval)
                except TimeoutError:
                    if not await self._renew_lease(job.id):
                        task.cancel()
                        try:
                            await task
                        except asyncio.CancelledError:
                            pass
                        raise RuntimeError(f"Worker lost lease for job {job.id}") from None
            await task
        except asyncio.CancelledError:
            if task is not None and not task.done():
                task.cancel()
                with suppress(asyncio.CancelledError):
                    await task
            raise
        except Exception as error:
            logger.exception(
                "Background job failed",
                extra={
                    "job_id": job.id,
                    "queue": job.queue,
                    "kind": job.kind,
                    "correlation_id": job.correlation_id,
                    "error_code": getattr(error, "code", None),
                    "retryable": getattr(error, "retryable", True) is not False,
                },
            )
            if getattr(error, "retryable", True) is False:
                await self._fail(job.id, str(error), retryable=False)
            else:
                await self._fail(job.id, str(error))
        else:
            await self._complete(job.id)

    async def _renew_lease(self, job_id: str) -> bool:
        lease_until = datetime.now(UTC) + timedelta(seconds=self.settings.job_lease_seconds)
        async with self.session_factory() as session, session.begin():
            result = await session.execute(
                update(BackgroundJob)
                .where(
                    BackgroundJob.id == job_id,
                    BackgroundJob.lease_owner == self.worker_id,
                    BackgroundJob.status == "processing",
                )
                .values(lease_until=lease_until)
            )
            return result.rowcount == 1

    async def _complete(self, job_id: str) -> None:
        async with self.session_factory() as session, session.begin():
            job = await session.scalar(
                select(BackgroundJob)
                .where(
                    BackgroundJob.id == job_id,
                    BackgroundJob.lease_owner == self.worker_id,
                    BackgroundJob.status == "processing",
                )
                .with_for_update()
            )
            if job is not None:
                job.status = "completed"
                job.lease_owner = None
                job.lease_until = None
                await self._record_test_chat_operation_event(
                    session,
                    job,
                    status="succeeded",
                )

    async def _fail(self, job_id: str, error_message: str, *, retryable: bool = True) -> None:
        now = datetime.now(UTC)
        async with self.session_factory() as session, session.begin():
            job = await session.scalar(
                select(BackgroundJob)
                .where(
                    BackgroundJob.id == job_id,
                    BackgroundJob.lease_owner == self.worker_id,
                    BackgroundJob.status == "processing",
                )
                .with_for_update()
            )
            if job is None:
                logger.warning(
                    "Job lease lost before failure could be recorded",
                    extra={"job_id": job_id},
                )
                return

            job.last_error = error_message[:2000]
            job.lease_owner = None
            job.lease_until = None
            if not retryable or job.attempts >= job.max_attempts:
                if job.kind == "process_inbound_event":
                    await self._escalate_dead_lettered_inbound_event(
                        session,
                        job=job,
                        error_message=error_message,
                        now=now,
                    )
                job.status = "dead_letter"
                if job.kind == "knowledge_document_process":
                    from ai_seller_core.persistence.knowledge_service import mark_document_failed

                    await mark_document_failed(
                        session,
                        project_id=job.project_id,
                        document_id=None,
                        operation_id=job.id,
                        code="knowledge_document_processing_failed",
                    )
                if job.kind == "reindex_knowledge":
                    from ai_seller_core.persistence.catalog_models import KnowledgeGeneration

                    generation = await session.scalar(
                        select(KnowledgeGeneration)
                        .where(
                            KnowledgeGeneration.project_id == job.project_id,
                            KnowledgeGeneration.id == job.payload.get("generation_id"),
                            KnowledgeGeneration.status == "building",
                        )
                        .with_for_update()
                    )
                    if generation is not None:
                        generation.status = "cancelled" if generation.cancel_requested else "failed"
                        generation.error_code = "knowledge_indexing_attempts_exhausted"
                        generation.completed_at = now
                if job.kind in {"catalog_sync_revision", "reindex_catalog"}:
                    from ai_seller_core.jobs.catalog_indexing import import_status, schedule_catchup
                    from ai_seller_core.persistence.catalog_pipeline_models import CatalogGeneration

                    generations = (
                        await session.scalars(
                            select(CatalogGeneration)
                            .where(
                                CatalogGeneration.project_id == job.project_id,
                                CatalogGeneration.executor_job_id == job.id,
                                CatalogGeneration.status == "building",
                            )
                            .with_for_update()
                        )
                    ).all()
                    for generation in generations:
                        generation.status = "failed"
                        generation.error_code = "indexing_attempts_exhausted"
                        generation.completed_at = now
                        await import_status(
                            session,
                            job.project_id,
                            generation.target_revision,
                            generation.id,
                            "failed",
                            generation.error_code,
                        )
                        await schedule_catchup(session, generation)
                await self._record_test_chat_operation_event(
                    session,
                    job,
                    status="failed",
                )
                if job.kind == "deliver_outbox_message":
                    outbox_id = job.payload.get("outbox_id")
                    if isinstance(outbox_id, str):
                        outbox_message = await session.scalar(
                            select(OutboxMessage)
                            .where(
                                OutboxMessage.project_id == job.project_id,
                                OutboxMessage.id == outbox_id,
                            )
                            .with_for_update()
                        )
                        if outbox_message is not None and outbox_message.status not in {
                            "delivered",
                            "sent",
                            "delivery_unknown",
                            "failed",
                            "expired",
                            "held",
                        }:
                            outbox_message.status = "failed"
                            outbox_message.last_error = error_message[:2000]
                            if outbox_message.chat_message_id is not None:
                                chat_message = await session.scalar(
                                    select(ChatMessage)
                                    .where(
                                        ChatMessage.project_id == job.project_id,
                                        ChatMessage.session_id == outbox_message.session_id,
                                        ChatMessage.id == outbox_message.chat_message_id,
                                    )
                                    .with_for_update()
                                )
                                if chat_message is not None:
                                    chat_message.delivery_status = "failed"
            else:
                job.status = "retrying"
                job.available_at = now + timedelta(seconds=retry_delay_seconds(job.attempts))
                await self._record_test_chat_operation_event(
                    session,
                    job,
                    status="queued",
                )

    @staticmethod
    async def _escalate_dead_lettered_inbound_event(
        session: AsyncSession,
        *,
        job: BackgroundJob,
        error_message: str,
        now: datetime,
    ) -> None:
        event_id = job.payload.get("inbox_event_id")
        if not isinstance(event_id, str):
            logger.error(
                "Dead-lettered inbound job has no inbox event id",
                extra={"job_id": job.id},
            )
            return

        event = await session.scalar(
            select(InboxEvent)
            .where(
                InboxEvent.id == event_id,
                InboxEvent.project_id == job.project_id,
            )
            .with_for_update()
        )
        if event is None or event.status in {"processed", "ignored"}:
            logger.error(
                "Dead-lettered inbound job has no pending inbox event",
                extra={"job_id": job.id, "inbox_event_id": event_id},
            )
            return

        event.status = "failed"
        event.processed_at = now
        event.last_error = error_message[:2000]
        if event.session_id is None:
            logger.warning(
                "Dead-lettered inbound event has no dialog session to escalate",
                extra={"job_id": job.id, "inbox_event_id": event.id},
            )
            return

        dialog = await session.scalar(
            select(DialogSession)
            .where(
                DialogSession.id == event.session_id,
                DialogSession.project_id == job.project_id,
            )
            .with_for_update()
        )
        if dialog is None or dialog.state != "active":
            logger.warning(
                "Dead-lettered inbound event has no active dialog to escalate",
                extra={"job_id": job.id, "inbox_event_id": event.id},
            )
            return

        existing_escalation = await session.scalar(
            select(Escalation)
            .where(
                Escalation.project_id == dialog.project_id,
                Escalation.session_id == dialog.id,
                Escalation.status.in_(("open", "searching", "missed")),
            )
            .with_for_update()
        )
        if existing_escalation is not None:
            return

        project = await session.get(Project, dialog.project_id)
        release = await session.scalar(
            select(AgentRelease).where(
                AgentRelease.id == dialog.release_id,
                AgentRelease.project_id == dialog.project_id,
            )
        )
        if project is None or release is None:
            logger.error(
                "Could not load dialog configuration for terminal escalation",
                extra={
                    "job_id": job.id,
                    "dialog_id": dialog.id,
                    "project_found": project is not None,
                    "release_found": release is not None,
                },
            )
            return

        dialog_settings_record = await get_active_dialog_settings(
            session,
            project_id=dialog.project_id,
        )
        dialog_settings = DialogSettingsV1.model_validate(dialog_settings_record.settings)
        await handoff_dialog_to_operator(
            session,
            account_id=project.account_id,
            project_id=dialog.project_id,
            session_id=dialog.id,
            reason="inbound_processing_failed",
            summary="Inbound message processing exhausted all retry attempts.",
            occurred_at=now,
            operator_accept_timeout_seconds=(
                dialog_settings.operator.handoff.accept_timeout_seconds
            ),
            operator_search_window_minutes=(dialog_settings.operator.handoff.search_window_minutes),
            after_missed_action=dialog_settings.operator.handoff.after_missed_action,
            correlation_id=event.correlation_id,
        )
