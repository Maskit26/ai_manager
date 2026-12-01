"""Store per-channel MAX webhook secret hashes."""

import sqlalchemy as sa
from alembic import op

revision = "20261212_max_webhook_secret"
down_revision = "20261211_idempotency_scope"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "channels",
        sa.Column("webhook_secret_hash", sa.String(length=255), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("channels", "webhook_secret_hash")
