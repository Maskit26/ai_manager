"""Allow an explicit contact-form refusal without contact or consent completion."""

import sqlalchemy as sa
from alembic import op

revision = "20270118_customer_skip"
down_revision = "20270117_customer_form"
branch_labels = None
depends_on = None


def _proof(*, allow_skip: bool) -> str:
    completed = (
        "(status = 'completed' AND next_field IS NULL AND accepted_values = '{}'::jsonb "
        "AND completed_at IS NOT NULL AND consent_accepted_at IS NOT NULL "
        "AND consent_action_ref IS NOT NULL)"
    )
    collecting = (
        "(status IN ('pending', 'collecting') AND next_field IS NOT NULL "
        "AND completed_at IS NULL AND consent_accepted_at IS NULL AND consent_action_ref IS NULL)"
    )
    if not allow_skip:
        return f"{completed} OR {collecting}"
    return (
        f"(({completed} OR {collecting}) AND skipped_at IS NULL) OR "
        "(status = 'skipped' AND next_field IS NULL AND accepted_values = '{}'::jsonb "
        "AND skipped_at IS NOT NULL AND completed_at IS NULL "
        "AND consent_accepted_at IS NULL AND consent_action_ref IS NULL)"
    )


def upgrade() -> None:
    op.add_column(
        "customer_contact_collections", sa.Column("skipped_at", sa.DateTime(timezone=True))
    )
    op.drop_constraint(
        "ck_customer_collections_completion_proof", "customer_contact_collections", type_="check"
    )
    op.drop_constraint(
        "ck_customer_collections_status", "customer_contact_collections", type_="check"
    )
    op.create_check_constraint(
        "ck_customer_collections_status",
        "customer_contact_collections",
        "status IN ('pending', 'collecting', 'completed', 'skipped')",
    )
    op.create_check_constraint(
        "ck_customer_collections_completion_proof",
        "customer_contact_collections",
        _proof(allow_skip=True),
    )
    _pending_indexes(allow_skip=True)


def _pending_indexes(*, allow_skip: bool) -> None:
    # Refusals are terminal, so another channel identity can collect its form.
    for suffix, column in (("card", "customer_id"), ("identity", "identity_id")):
        name = f"uq_customer_collections_pending_{suffix}"
        op.drop_index(name, table_name="customer_contact_collections")
        op.create_index(
            name,
            "customer_contact_collections",
            ["project_id", column],
            unique=True,
            postgresql_where=sa.text(
                "status IN ('pending', 'collecting')" if allow_skip else "status <> 'completed'"
            ),
        )


def downgrade() -> None:
    op.execute(
        "DO $$ BEGIN IF EXISTS (SELECT 1 FROM customer_contact_collections "
        "WHERE status = 'skipped') THEN RAISE EXCEPTION "
        "'Cannot discard customer contact-form refusal evidence'; END IF; END $$"
    )
    op.drop_constraint(
        "ck_customer_collections_completion_proof", "customer_contact_collections", type_="check"
    )
    op.drop_constraint(
        "ck_customer_collections_status", "customer_contact_collections", type_="check"
    )
    op.create_check_constraint(
        "ck_customer_collections_status",
        "customer_contact_collections",
        "status IN ('pending', 'collecting', 'completed')",
    )
    op.create_check_constraint(
        "ck_customer_collections_completion_proof",
        "customer_contact_collections",
        _proof(allow_skip=False),
    )
    _pending_indexes(allow_skip=False)
    op.drop_column("customer_contact_collections", "skipped_at")
