"""Add atomic provider-call claims to Dancoin reservations.

Revision ID: 20261224_provider_claims
Revises: 20261223_runtime_projections
"""

import sqlalchemy as sa
from alembic import op

revision = "20261224_provider_claims"
down_revision = "20261223_runtime_projections"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "dancoin_reservations",
        sa.Column(
            "provider_claimed_at",
            sa.DateTime(timezone=True),
            nullable=True,
        ),
    )


def downgrade() -> None:
    op.drop_column("dancoin_reservations", "provider_claimed_at")
