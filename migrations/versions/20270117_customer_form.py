"""Atomically bind contact profiles to immutable collection consent evidence."""

import sqlalchemy as sa
from alembic import op

revision = "20270117_customer_form"
down_revision = "20270116_customer_collection"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "customers", sa.Column("revision", sa.Integer(), nullable=False, server_default="1")
    )
    op.add_column("customers", sa.Column("active_collection_id", sa.String(36)))
    op.create_check_constraint("ck_customers_revision", "customers", "revision >= 1")
    for column in (
        sa.Column("phone_default_region", sa.String(2)),
        sa.Column("consent_accepted_at", sa.DateTime(timezone=True)),
        sa.Column("consent_action_ref", sa.String(200)),
        sa.Column("completed_at", sa.DateTime(timezone=True)),
    ):
        op.add_column("customer_contact_collections", column)
    # Keep only configuration context; historical profiles are not consent evidence.
    op.execute("""
        UPDATE customer_contact_collections AS c
        SET phone_default_region = p.settings->'customer_collection'->>'phone_default_region'
        FROM projects p WHERE p.id = c.project_id
    """)
    op.create_unique_constraint(
        "uq_customer_collections_card",
        "customer_contact_collections",
        ["project_id", "id", "customer_id"],
    )
    op.create_unique_constraint(
        "uq_customer_collections_consent_action",
        "customer_contact_collections",
        ["project_id", "consent_action_ref"],
    )
    op.create_index(
        "uq_customer_collections_pending_card",
        "customer_contact_collections",
        ["project_id", "customer_id"],
        unique=True,
        postgresql_where=sa.text("status <> 'completed'"),
    )
    op.create_check_constraint(
        "ck_customer_collections_completion_proof",
        "customer_contact_collections",
        "(status = 'completed' AND next_field IS NULL "
        "AND accepted_values = '{}'::jsonb AND completed_at IS NOT NULL "
        "AND consent_accepted_at IS NOT NULL AND consent_action_ref IS NOT NULL) "
        "OR (status <> 'completed' AND next_field IS NOT NULL "
        "AND completed_at IS NULL AND consent_accepted_at IS NULL AND consent_action_ref IS NULL)",
    )
    op.create_foreign_key(
        "fk_customers_active_collection",
        "customers",
        "customer_contact_collections",
        ["project_id", "active_collection_id", "id"],
        ["project_id", "id", "customer_id"],
        ondelete="RESTRICT",
    )
    op.execute("""
        CREATE FUNCTION guard_customer_collection_completion() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF OLD.status = 'completed' AND
                ROW(NEW.id, NEW.project_id, NEW.customer_id, NEW.identity_id,
                    NEW.schema_version, NEW.schema_revision, NEW.consent_version,
                    NEW.phone_default_region, NEW.status, NEW.next_field, NEW.accepted_values,
                    NEW.revision, NEW.consent_accepted_at, NEW.consent_action_ref, NEW.completed_at)
                IS DISTINCT FROM
                ROW(OLD.id, OLD.project_id, OLD.customer_id, OLD.identity_id,
                    OLD.schema_version, OLD.schema_revision, OLD.consent_version,
                    OLD.phone_default_region, OLD.status, OLD.next_field, OLD.accepted_values,
                    OLD.revision, OLD.consent_accepted_at, OLD.consent_action_ref, OLD.completed_at)
            THEN
                RAISE EXCEPTION 'completed customer collection is immutable';
            END IF;
            RETURN NEW;
        END; $$
    """)
    op.execute("""
        CREATE TRIGGER customer_collection_completion_immutable
        BEFORE UPDATE ON customer_contact_collections
        FOR EACH ROW EXECUTE FUNCTION guard_customer_collection_completion()
    """)
    op.execute("""
        CREATE FUNCTION guard_customer_active_collection() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.active_collection_id IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM customer_contact_collections c
                WHERE c.project_id = NEW.project_id AND c.customer_id = NEW.id
                  AND c.id = NEW.active_collection_id AND c.status = 'completed'
            ) THEN
                RAISE EXCEPTION 'active customer collection must be completed';
            END IF;
            RETURN NEW;
        END; $$
    """)
    op.execute("""
        CREATE TRIGGER customer_active_collection_completed
        BEFORE INSERT OR UPDATE OF active_collection_id ON customers
        FOR EACH ROW EXECUTE FUNCTION guard_customer_active_collection()
    """)


def downgrade():
    op.execute("""
        DO $$ BEGIN
            IF EXISTS (SELECT 1 FROM customer_contact_collections WHERE status = 'completed') THEN
                RAISE EXCEPTION 'cannot discard accepted customer consent evidence on downgrade';
            END IF;
        END $$
    """)
    op.execute("DROP TRIGGER customer_active_collection_completed ON customers")
    op.execute("DROP FUNCTION guard_customer_active_collection()")
    op.execute(
        "DROP TRIGGER customer_collection_completion_immutable ON customer_contact_collections"
    )
    op.execute("DROP FUNCTION guard_customer_collection_completion()")
    op.drop_constraint("fk_customers_active_collection", "customers", type_="foreignkey")
    op.drop_constraint("ck_customers_revision", "customers", type_="check")
    op.drop_column("customers", "active_collection_id")
    op.drop_column("customers", "revision")
    op.drop_constraint(
        "ck_customer_collections_completion_proof",
        "customer_contact_collections",
        type_="check",
    )
    op.drop_index("uq_customer_collections_pending_card", table_name="customer_contact_collections")
    op.drop_constraint(
        "uq_customer_collections_consent_action",
        "customer_contact_collections",
        type_="unique",
    )
    op.drop_constraint(
        "uq_customer_collections_card", "customer_contact_collections", type_="unique"
    )
    for column in (
        "completed_at",
        "consent_action_ref",
        "consent_accepted_at",
        "phone_default_region",
    ):
        op.drop_column("customer_contact_collections", column)
