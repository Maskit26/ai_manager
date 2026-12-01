"""Store MAX bot credentials and registration state per channel."""

import sqlalchemy as sa
from alembic import op

revision = "20261213_max_channel_connection"
down_revision = "20261212_max_webhook_secret"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "channels",
        sa.Column("max_bot_id", sa.String(length=100), nullable=True),
    )
    op.add_column(
        "channels",
        sa.Column("max_bot_access_token_encrypted", sa.Text(), nullable=True),
    )
    op.add_column(
        "channels",
        sa.Column("max_webhook_secret_encrypted", sa.Text(), nullable=True),
    )
    op.add_column(
        "channels",
        sa.Column("max_webhook_registered_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_unique_constraint(
        "uq_channels_max_bot_id",
        "channels",
        ["max_bot_id"],
    )


def downgrade() -> None:
    op.drop_constraint("uq_channels_max_bot_id", "channels", type_="unique")
    op.drop_column("channels", "max_webhook_registered_at")
    op.drop_column("channels", "max_webhook_secret_encrypted")
    op.drop_column("channels", "max_bot_access_token_encrypted")
    op.drop_column("channels", "max_bot_id")
