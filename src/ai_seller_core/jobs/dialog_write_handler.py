from __future__ import annotations

from collections.abc import Callable
from typing import Any

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.dialog.session_service import (
    MessageInput,
    OutboundIntent,
    commit_internal_message,
    commit_turn,
)
from ai_seller_core.jobs.worker import JobHandler
from ai_seller_core.persistence.models import DialogSession
from ai_seller_core.persistence.session_lease import acquire_session_lease


def build_dialog_write_handler(
    *,
    worker_id: str,
    lease_seconds: int,
    session_factory: Callable[[], AsyncSession],
) -> JobHandler:
    async def process_dialog_write(payload: dict[str, Any]) -> None:
        project_id = payload.get("project_id")
        dialog_id = payload.get("dialog_id")
        message_id = payload.get("message_id")
        role = payload.get("role")
        text = payload.get("text")
        author_id = payload.get("author_id")
        correlation_id = payload.get("correlation_id")
        if not all(
            isinstance(value, str) and value
            for value in (
                project_id,
                dialog_id,
                message_id,
                text,
                author_id,
                correlation_id,
            )
        ):
            raise ValueError("Malformed dialog write job")
        if role not in {"operator", "system"}:
            raise ValueError("Unsupported dialog write role")

        async with session_factory() as session, session.begin():
            dialog = await session.scalar(
                select(DialogSession)
                .where(
                    DialogSession.project_id == project_id,
                    DialogSession.id == dialog_id,
                )
                .with_for_update()
            )
            if dialog is None:
                raise LookupError(f"Dialog session {dialog_id!r} does not exist")
            lease = await acquire_session_lease(
                session,
                project_id=project_id,
                session_id=dialog_id,
                owner=worker_id,
                lease_seconds=lease_seconds,
            )
            if lease is None:
                raise RuntimeError("Dialog session is currently leased")

            message = MessageInput(
                role=role,
                content={"text": text, "author_id": author_id},
                id=message_id,
            )
            if role == "operator":
                await commit_turn(
                    session,
                    lease=lease,
                    inbound=None,
                    outbound=(message,),
                    outbox=(
                        OutboundIntent(
                            payload={"text": text},
                            idempotency_key=f"operator:{message_id}",
                            correlation_id=correlation_id,
                        ),
                    ),
                    correlation_id=correlation_id,
                )
            else:
                await commit_internal_message(
                    session,
                    lease=lease,
                    message=message,
                    correlation_id=correlation_id,
                )

    return process_dialog_write
