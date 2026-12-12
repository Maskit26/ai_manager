"""Allow zero-amount Dancoin reservations."""

from alembic import op

revision = "20261230_zero_dancoin"
down_revision = "20261229_dialog_settings"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_constraint(
        "ck_dancoin_transactions_amount_nonzero",
        "dancoin_transactions",
        type_="check",
    )
    op.create_check_constraint(
        "ck_dancoin_transactions_amount_nonzero",
        "dancoin_transactions",
        "amount <> 0 OR type IN ('reserve', 'release', 'timeout_charge')",
    )
    op.drop_constraint(
        "ck_dancoin_reservations_amount_positive",
        "dancoin_reservations",
        type_="check",
    )
    op.create_check_constraint(
        "ck_dancoin_reservations_amount_nonnegative",
        "dancoin_reservations",
        "amount >= 0",
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_dancoin_reservations_amount_nonnegative",
        "dancoin_reservations",
        type_="check",
    )
    op.create_check_constraint(
        "ck_dancoin_reservations_amount_positive",
        "dancoin_reservations",
        "amount > 0",
    )
    op.drop_constraint(
        "ck_dancoin_transactions_amount_nonzero",
        "dancoin_transactions",
        type_="check",
    )
    op.create_check_constraint(
        "ck_dancoin_transactions_amount_nonzero",
        "dancoin_transactions",
        "amount <> 0",
    )
