"""Store test-chat handoff preview metadata."""

from collections.abc import Sequence

import sqlalchemy as sa
from alembic import op

revision: str = "20261220_test_chat_preview"
down_revision: str | None = "20261219_test_chat_storage"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.add_column(
        "agent_test_messages",
        sa.Column("handoff_preview_reason", sa.Text(), nullable=True),
    )
    op.add_column(
        "agent_test_messages",
        sa.Column("failure_code", sa.String(length=100), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("agent_test_messages", "failure_code")
    op.drop_column("agent_test_messages", "handoff_preview_reason")
