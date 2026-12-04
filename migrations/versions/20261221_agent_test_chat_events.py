"""Persist events for isolated agent test chats."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "20261221_test_chat_events"
down_revision: str | None = "20261220_test_chat_preview"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.create_table(
        "agent_test_chat_events",
        sa.Column("id", sa.String(length=36), nullable=False),
        sa.Column("test_session_id", sa.String(length=36), nullable=False),
        sa.Column("event_type", sa.String(length=80), nullable=False),
        sa.Column("message_id", sa.String(length=36), nullable=True),
        sa.Column("operation_id", sa.String(length=36), nullable=True),
        sa.Column("status", sa.String(length=24), nullable=True),
        sa.Column("error_code", sa.String(length=100), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint(
            "event_type IN "
            "('test.session.updated', 'test.message.created', "
            "'test.operation.updated')",
            name="ck_agent_test_chat_events_type",
        ),
        sa.CheckConstraint(
            "(event_type = 'test.session.updated' AND message_id IS NULL "
            "AND operation_id IS NULL AND status IS NULL) OR "
            "(event_type = 'test.message.created' AND message_id IS NOT NULL "
            "AND operation_id IS NULL AND status IS NULL) OR "
            "(event_type = 'test.operation.updated' AND message_id IS NULL "
            "AND operation_id IS NOT NULL AND status IS NOT NULL)",
            name="ck_agent_test_chat_events_payload",
        ),
        sa.CheckConstraint(
            "status IS NULL OR status IN "
            "('queued', 'processing', 'succeeded', 'failed')",
            name="ck_agent_test_chat_events_operation_status",
        ),
        sa.ForeignKeyConstraint(
            ["test_session_id"],
            ["agent_test_sessions.id"],
            name="fk_agent_test_chat_events_session",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["message_id"],
            ["agent_test_messages.id"],
            name="fk_agent_test_chat_events_message",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["operation_id"],
            ["background_jobs.id"],
            name="fk_agent_test_chat_events_operation",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_agent_test_chat_events_created",
        "agent_test_chat_events",
        ["created_at", "id"],
    )
    op.create_index(
        "ix_agent_test_chat_events_session_created",
        "agent_test_chat_events",
        ["test_session_id", "created_at"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_agent_test_chat_events_session_created",
        table_name="agent_test_chat_events",
    )
    op.drop_index(
        "ix_agent_test_chat_events_created",
        table_name="agent_test_chat_events",
    )
    op.drop_table("agent_test_chat_events")
