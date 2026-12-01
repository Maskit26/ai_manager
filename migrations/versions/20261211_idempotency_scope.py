"""Scope durable idempotency keys to their project."""

from alembic import op

revision = "20261211_idempotency_scope"
down_revision = "20261210_refresh_token_sessions"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_constraint(
        "uq_background_jobs_idempotency",
        "background_jobs",
        type_="unique",
    )
    op.create_unique_constraint(
        "uq_background_jobs_project_idempotency",
        "background_jobs",
        ["project_id", "idempotency_key"],
    )
    op.drop_constraint("uq_outbox_idempotency", "outbox", type_="unique")
    op.create_unique_constraint(
        "uq_outbox_project_idempotency",
        "outbox",
        ["project_id", "idempotency_key"],
    )


def downgrade() -> None:
    op.drop_constraint(
        "uq_outbox_project_idempotency",
        "outbox",
        type_="unique",
    )
    op.create_unique_constraint(
        "uq_outbox_idempotency",
        "outbox",
        ["idempotency_key"],
    )
    op.drop_constraint(
        "uq_background_jobs_project_idempotency",
        "background_jobs",
        type_="unique",
    )
    op.create_unique_constraint(
        "uq_background_jobs_idempotency",
        "background_jobs",
        ["idempotency_key"],
    )
