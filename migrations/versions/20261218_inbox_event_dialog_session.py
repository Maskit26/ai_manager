"""Associate processed inbox events with their dialog session."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "20261218_inbox_session"
down_revision = "20261217_escalation_offers"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "inbox",
        sa.Column("session_id", sa.String(length=100), nullable=True),
    )
    op.create_foreign_key(
        "fk_inbox_session_id_dialog_sessions",
        "inbox",
        "dialog_sessions",
        ["session_id"],
        ["id"],
        ondelete="SET NULL",
    )


def downgrade() -> None:
    op.drop_constraint(
        "fk_inbox_session_id_dialog_sessions",
        "inbox",
        type_="foreignkey",
    )
    op.drop_column("inbox", "session_id")
