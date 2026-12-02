"""Add updated_at to catalog_import_errors."""

import sqlalchemy as sa
from alembic import op

revision = "20261214_catalog_import_errors"
down_revision = "20261213_max_channel_connection"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "catalog_import_errors",
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            nullable=False,
            server_default=sa.func.now(),
        ),
    )


def downgrade() -> None:
    op.drop_column("catalog_import_errors", "updated_at")
