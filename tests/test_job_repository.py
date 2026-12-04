import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import AsyncMock

from sqlalchemy.dialects.postgresql import dialect

from ai_seller_core.jobs.repository import enqueue_job


def test_enqueue_job_uses_requested_available_at():
    async def run() -> None:
        scheduled_at = datetime(2026, 12, 17, 12, 30, tzinfo=UTC)
        job = SimpleNamespace(
            id="job-id",
            queue="inbound_dialog",
            kind="process_escalation_offer",
            priority=0,
            payload={"project_id": "project-id", "escalation_id": "escalation-id"},
            available_at=scheduled_at,
        )
        session = AsyncMock()
        session.execute.return_value = SimpleNamespace(
            scalar_one_or_none=lambda: job.id
        )
        session.scalar.return_value = job

        result = await enqueue_job(
            session,
            project_id="project-id",
            queue=job.queue,
            kind=job.kind,
            payload={"escalation_id": "escalation-id"},
            idempotency_key="escalation-offer:escalation-id:1",
            correlation_id="correlation-id",
            available_at=scheduled_at,
        )

        statement = session.execute.await_args.args[0]
        assert statement.compile(dialect=dialect()).params["available_at"] == scheduled_at
        assert result is job

    asyncio.run(run())
