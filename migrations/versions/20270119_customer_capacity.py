"""Read-side application revisions and permanent customer capacity purchases."""

import sqlalchemy as sa
from alembic import op

revision = "20270119_customer_capacity"
down_revision = "20270118_customer_skip"
branch_labels = None
depends_on = None


def _transaction_types(*, capacity: bool) -> str:
    values = [
        "grant",
        "purchase",
        "reserve",
        "settle",
        "release",
        "spend_agent",
        "refund",
        "timeout_charge",
        "expire",
        "adjustment",
    ]
    if capacity:
        values.append("customer_capacity_purchase")
    return "type IN (" + ", ".join(repr(value) for value in values) + ")"


def upgrade() -> None:
    op.add_column("leads", sa.Column("revision", sa.Integer(), nullable=False, server_default="1"))
    op.create_check_constraint("ck_leads_revision", "leads", "revision >= 1")
    op.create_index("ix_customers_project_created", "customers", ["project_id", "created_at", "id"])
    op.create_index(
        "ix_leads_project_customer_created",
        "leads",
        ["project_id", "customer_id", "created_at", "id"],
    )
    op.create_unique_constraint(
        "uq_dancoin_transactions_id_account_id", "dancoin_transactions", ["id", "account_id"]
    )
    op.drop_constraint("ck_dancoin_transactions_type", "dancoin_transactions", type_="check")
    op.create_check_constraint(
        "ck_dancoin_transactions_type", "dancoin_transactions", _transaction_types(capacity=True)
    )
    op.create_table(
        "customer_capacity_purchases",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("project_id", sa.String(100), nullable=False),
        sa.Column("account_id", sa.String(36), nullable=False),
        sa.Column("business_reference", sa.String(200), nullable=False),
        sa.Column("idempotency_key_hash", sa.String(64), nullable=False),
        sa.Column("request_hash", sa.String(64), nullable=False),
        sa.Column("transaction_id", sa.String(36), nullable=False),
        sa.Column("slots", sa.Integer(), nullable=False),
        sa.Column("charged_amount", sa.Numeric(12, 2), nullable=False),
        sa.Column("capacity_revision", sa.Integer(), nullable=False),
        sa.Column("effective_limit", sa.Integer(), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.UniqueConstraint("business_reference", name="uq_customer_capacity_business_reference"),
        sa.UniqueConstraint("transaction_id", name="uq_customer_capacity_transaction"),
        sa.UniqueConstraint(
            "project_id", "idempotency_key_hash", name="uq_customer_capacity_command"
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "account_id"],
            ["projects.id", "projects.account_id"],
            name="fk_customer_capacity_project_account",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["transaction_id", "account_id"],
            ["dancoin_transactions.id", "dancoin_transactions.account_id"],
            name="fk_customer_capacity_transaction_account",
            ondelete="RESTRICT",
        ),
        sa.CheckConstraint(
            "slots = 50 AND charged_amount = 100", name="ck_customer_capacity_package"
        ),
        sa.CheckConstraint(
            "capacity_revision >= 1 AND effective_limit >= 50", name="ck_customer_capacity_result"
        ),
    )
    op.create_index(
        "ix_customer_capacity_project_created",
        "customer_capacity_purchases",
        ["project_id", "created_at", "id"],
    )
    op.execute("""
        CREATE FUNCTION guard_customer_capacity_purchase() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP = 'UPDATE' THEN
                RAISE EXCEPTION 'customer capacity purchase is immutable';
            END IF;
            IF NOT EXISTS (
                SELECT 1 FROM dancoin_transactions t
                WHERE t.id = NEW.transaction_id AND t.account_id = NEW.account_id
                  AND t.reference = NEW.business_reference
                  AND t.type = 'customer_capacity_purchase' AND t.amount = -NEW.charged_amount
            ) THEN
                RAISE EXCEPTION 'customer capacity purchase requires its paid ledger entry';
            END IF;
            RETURN NEW;
        END; $$
    """)
    op.execute("""
        CREATE TRIGGER customer_capacity_purchase_paid
        BEFORE INSERT ON customer_capacity_purchases
        FOR EACH ROW EXECUTE FUNCTION guard_customer_capacity_purchase()
    """)
    op.execute("""
        CREATE TRIGGER customer_capacity_purchase_immutable
        BEFORE UPDATE ON customer_capacity_purchases
        FOR EACH ROW EXECUTE FUNCTION guard_customer_capacity_purchase()
    """)


def downgrade() -> None:
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM customer_capacity_purchases)
               OR EXISTS (SELECT 1 FROM dancoin_transactions
                          WHERE type='customer_capacity_purchase')
            THEN RAISE EXCEPTION 'cannot discard customer capacity purchase evidence'; END IF;
        END $$
    """)
    op.execute("DROP TRIGGER customer_capacity_purchase_immutable ON customer_capacity_purchases")
    op.execute("DROP TRIGGER customer_capacity_purchase_paid ON customer_capacity_purchases")
    op.execute("DROP FUNCTION guard_customer_capacity_purchase()")
    op.drop_table("customer_capacity_purchases")
    op.drop_constraint(
        "uq_dancoin_transactions_id_account_id", "dancoin_transactions", type_="unique"
    )
    op.drop_constraint("ck_dancoin_transactions_type", "dancoin_transactions", type_="check")
    op.create_check_constraint(
        "ck_dancoin_transactions_type", "dancoin_transactions", _transaction_types(capacity=False)
    )
    op.drop_index("ix_leads_project_customer_created", table_name="leads")
    op.drop_index("ix_customers_project_created", table_name="customers")
    op.drop_constraint("ck_leads_revision", "leads", type_="check")
    op.drop_column("leads", "revision")
