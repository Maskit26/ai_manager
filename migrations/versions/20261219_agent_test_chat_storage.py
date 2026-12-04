"""Add persistent isolated agent test chat storage."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "20261219_test_chat_storage"
down_revision = "20261218_inbox_session"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "agent_drafts",
        sa.Column("revision", sa.Integer(), server_default=sa.text("1"), nullable=False),
    )
    op.create_check_constraint(
        "ck_agent_drafts_revision_positive",
        "agent_drafts",
        "revision > 0",
    )

    op.create_table(
        "agent_test_sessions",
        sa.Column("id", sa.String(length=36), nullable=False),
        sa.Column("project_id", sa.String(length=100), nullable=False),
        sa.Column("agent_id", sa.String(length=36), nullable=False),
        sa.Column("created_by_user_id", sa.Text(), nullable=False),
        sa.Column("current_run_id", sa.String(length=36), nullable=False),
        sa.Column(
            "is_paused",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
        ),
        sa.Column(
            "last_activity_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["created_by_user_id"],
            ["users.id"],
            name="fk_agent_test_sessions_user",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "agent_id"],
            ["agents.project_id", "agents.id"],
            name="fk_agent_test_sessions_agent",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "project_id",
            "agent_id",
            "created_by_user_id",
            name="uq_agent_test_sessions_project_agent_user",
        ),
    )
    op.create_index(
        "ix_agent_test_sessions_last_activity_at",
        "agent_test_sessions",
        ["last_activity_at"],
    )

    op.create_table(
        "agent_test_messages",
        sa.Column("id", sa.String(length=36), nullable=False),
        sa.Column("test_session_id", sa.String(length=36), nullable=False),
        sa.Column("run_id", sa.String(length=36), nullable=False),
        sa.Column("role", sa.String(length=16), nullable=False),
        sa.Column("content", sa.Text(), nullable=False),
        sa.Column(
            "status",
            sa.String(length=24),
            server_default=sa.text("'pending'"),
            nullable=False,
        ),
        sa.Column("draft_revision", sa.Integer(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint(
            "role IN ('user', 'assistant')",
            name="ck_agent_test_messages_role",
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'processing', 'succeeded', 'failed')",
            name="ck_agent_test_messages_status",
        ),
        sa.CheckConstraint(
            "(role = 'user' AND draft_revision IS NULL) OR "
            "(role = 'assistant' AND draft_revision IS NOT NULL AND draft_revision > 0)",
            name="ck_agent_test_messages_draft_revision",
        ),
        sa.ForeignKeyConstraint(
            ["test_session_id"],
            ["agent_test_sessions.id"],
            name="fk_agent_test_messages_session",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_agent_test_messages_session_created",
        "agent_test_messages",
        ["test_session_id", "created_at"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_agent_test_messages_session_created",
        table_name="agent_test_messages",
    )
    op.drop_table("agent_test_messages")
    op.drop_index(
        "ix_agent_test_sessions_last_activity_at",
        table_name="agent_test_sessions",
    )
    op.drop_table("agent_test_sessions")
    op.drop_constraint(
        "ck_agent_drafts_revision_positive",
        "agent_drafts",
        type_="check",
    )
    op.drop_column("agent_drafts", "revision")
