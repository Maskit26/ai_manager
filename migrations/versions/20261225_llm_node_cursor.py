"""Add durable LLM node cursor and typed dialog variables.

Revision ID: 20261225_llm_node_cursor
Revises: 20261224_provider_claims
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "20261225_llm_node_cursor"
down_revision = "20261224_provider_claims"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "dialog_sessions",
        sa.Column("active_scenario_id", sa.String(length=100), nullable=True),
    )
    op.add_column(
        "dialog_sessions",
        sa.Column("active_node_id", sa.String(length=100), nullable=True),
    )
    op.create_check_constraint(
        "ck_dialog_sessions_active_node_cursor_pair",
        "dialog_sessions",
        "(active_scenario_id IS NULL) = (active_node_id IS NULL)",
    )
    op.create_table(
        "dialog_variables",
        sa.Column("id", sa.String(length=36), nullable=False),
        sa.Column("project_id", sa.String(length=100), nullable=False),
        sa.Column("session_id", sa.String(length=100), nullable=False),
        sa.Column("key", sa.String(length=200), nullable=False),
        sa.Column("value_type", sa.String(length=32), nullable=False),
        sa.Column(
            "value_jsonb",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
        ),
        sa.Column("source_scenario_id", sa.String(length=100), nullable=False),
        sa.Column("source_node_id", sa.String(length=100), nullable=False),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint(
            "value_type IN ('string', 'integer', 'decimal', 'boolean')",
            name="ck_dialog_variables_value_type",
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "session_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id"],
            name="fk_dialog_variables_session",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_dialog_variables"),
        sa.UniqueConstraint(
            "project_id",
            "session_id",
            "key",
            name="uq_dialog_variables_project_session_key",
        ),
    )


def downgrade() -> None:
    op.drop_table("dialog_variables")
    op.drop_constraint(
        "ck_dialog_sessions_active_node_cursor_pair",
        "dialog_sessions",
        type_="check",
    )
    op.drop_column("dialog_sessions", "active_node_id")
    op.drop_column("dialog_sessions", "active_scenario_id")
