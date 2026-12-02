"""Add visual editor layout to agent drafts."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "20261215_agent_draft_layout"
down_revision = "20261214_catalog_import_errors"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "agent_drafts",
        sa.Column(
            "layout",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
    )
    op.create_check_constraint(
        "ck_agent_drafts_layout_object",
        "agent_drafts",
        "jsonb_typeof(layout) = 'object'",
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_agent_drafts_layout_object",
        "agent_drafts",
        type_="check",
    )
    op.drop_column("agent_drafts", "layout")
