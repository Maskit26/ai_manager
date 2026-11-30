"""Add opaque refresh token sessions."""

import sqlalchemy as sa
from alembic import op

revision = "20261210_refresh_token_sessions"
down_revision = "20261209_websocket_tickets"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "refresh_token_sessions",
        sa.Column("id", sa.String(length=36), nullable=False),
        sa.Column("token_hash", sa.String(length=64), nullable=False),
        sa.Column("family_id", sa.String(length=36), nullable=False),
        sa.Column("identity_id", sa.String(length=36), nullable=False),
        sa.Column("user_id", sa.Text(), nullable=False),
        sa.Column("account_id", sa.String(length=36), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("revoked_at", sa.DateTime(timezone=True), nullable=True),
        sa.Column("replaced_by_hash", sa.String(length=64), nullable=True),
        sa.ForeignKeyConstraint(
            ["account_id"],
            ["accounts.id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["identity_id"],
            ["user_identities.id"],
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["user_id"],
            ["users.id"],
            name="fk_refresh_token_sessions_user_id_users",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "token_hash",
            name="uq_refresh_token_sessions_token_hash",
        ),
    )
    op.create_index(
        "ix_refresh_token_sessions_family_id",
        "refresh_token_sessions",
        ["family_id"],
    )
    op.create_index(
        "ix_refresh_token_sessions_user_account",
        "refresh_token_sessions",
        ["user_id", "account_id"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_refresh_token_sessions_user_account",
        table_name="refresh_token_sessions",
    )
    op.drop_index(
        "ix_refresh_token_sessions_family_id",
        table_name="refresh_token_sessions",
    )
    op.drop_table("refresh_token_sessions")
