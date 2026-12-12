import asyncio
from datetime import UTC, datetime
from types import SimpleNamespace

from ai_seller_core.dialog.settings import DEFAULT_DIALOG_SETTINGS
from ai_seller_core.jobs import inbox


def test_ingest_resets_quiet_period_for_pending_messages(monkeypatch) -> None:
    pending_job = SimpleNamespace(available_at=None)
    queued_jobs = []

    class _Session:
        async def scalar(self, statement):
            return "new-event-id"

        async def scalars(self, statement):
            return [pending_job]

    async def get_settings(session, *, project_id):
        return SimpleNamespace(settings=DEFAULT_DIALOG_SETTINGS)

    async def enqueue(session, **kwargs):
        queued_jobs.append(kwargs)

    monkeypatch.setattr(inbox, "get_active_dialog_settings", get_settings)
    monkeypatch.setattr(inbox, "enqueue_job", enqueue)

    async def scenario():
        now = datetime.now(UTC)
        result = await inbox.ingest_channel_event(
            _Session(),
            project_id="project-1",
            channel_id="channel-1",
            provider_event_id="provider-event-1",
            event_type="message",
            normalized_event={"external_chat_id": "chat-1", "text": "hello"},
            correlation_id="correlation-1",
        )
        return now, result

    now, result = asyncio.run(scenario())
    assert result.event_id == "new-event-id"
    assert result.duplicate is False
    assert pending_job.available_at is not None
    assert pending_job.available_at > now
    assert queued_jobs[0]["available_at"] == pending_job.available_at
