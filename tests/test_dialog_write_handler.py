import asyncio
from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from ai_seller_core.dialog.settings import DEFAULT_DIALOG_SETTINGS, DialogSettingsV1
from ai_seller_core.jobs import dialog_write_handler


def test_operator_message_applies_pause_and_auto_resume_settings(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    async def run() -> None:
        settings = DialogSettingsV1.model_validate(DEFAULT_DIALOG_SETTINGS)
        settings = settings.model_copy(
            update={
                "operator": settings.operator.model_copy(
                    update={"auto_resume_after_seconds": 45}
                )
            }
        )
        dialog = SimpleNamespace(
            automation_paused=False,
            automation_resume_at=None,
        )
        session = SimpleNamespace(
            scalar=AsyncMock(side_effect=[dialog, None]),
        )

        @asynccontextmanager
        async def transaction():
            yield

        session.begin = transaction

        @asynccontextmanager
        async def session_context():
            yield session

        lease = object()
        monkeypatch.setattr(
            dialog_write_handler,
            "acquire_session_lease",
            AsyncMock(return_value=lease),
        )
        monkeypatch.setattr(
            dialog_write_handler,
            "get_active_dialog_settings",
            AsyncMock(return_value=SimpleNamespace(settings=settings)),
        )
        commit_turn = AsyncMock()
        monkeypatch.setattr(dialog_write_handler, "commit_turn", commit_turn)
        handler = dialog_write_handler.build_dialog_write_handler(
            worker_id="worker-1",
            lease_seconds=30,
            session_factory=session_context,
        )

        before = datetime.now(UTC)
        await handler(
            {
                "project_id": "project-1",
                "dialog_id": "dialog-1",
                "message_id": "operator-message-1",
                "role": "operator",
                "text": "Please pause",
                "author_id": "operator-1",
                "correlation_id": "correlation-1",
            }
        )
        after = datetime.now(UTC)

        assert dialog.automation_paused is True
        assert isinstance(dialog.automation_resume_at, datetime)
        assert before + timedelta(seconds=45) <= dialog.automation_resume_at
        assert dialog.automation_resume_at <= after + timedelta(seconds=45)
        commit_turn.assert_awaited_once()

    asyncio.run(run())
