"""Add short-lived one-time realtime connection tickets."""

import sqlalchemy as sa
from alembic import op

revision = "20261209_websocket_tickets"
down_revision = "20261208_billing_api"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "realtime_tickets",
        sa.Column("id", sa.String(length=36), nullable=False),
        sa.Column("account_id", sa.String(length=36), nullable=False),
        sa.Column("user_id", sa.String(length=36), nullable=False),
        sa.Column("token_hash", sa.String(length=64), nullable=False),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("used_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
        sa.ForeignKeyConstraint(
            ["account_id"],
            ["accounts.id"],
            name="fk_realtime_tickets_account",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["user_id"],
            ["users.id"],
            name="fk_realtime_tickets_user",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_realtime_tickets"),
        sa.UniqueConstraint("token_hash", name="uq_realtime_tickets_token_hash"),
    )
    op.create_index(
        "ix_realtime_tickets_expires_at",
        "realtime_tickets",
        ["expires_at"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_realtime_tickets_expires_at",
        table_name="realtime_tickets",
    )
    op.drop_table("realtime_tickets")
