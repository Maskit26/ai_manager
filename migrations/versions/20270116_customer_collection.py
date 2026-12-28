"""Persist fixed contact form versions and purpose-bound buyer contexts."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "20270116_customer_collection"
down_revision = "20270115_customer_identity"
branch_labels = None
depends_on = None


def upgrade():
    op.create_unique_constraint(
        "uq_customer_identities_card", "customer_identities", ["project_id", "id", "customer_id"]
    )
    op.create_table(
        "customer_consent_versions",
        sa.Column("project_id", sa.String(100), primary_key=True),
        sa.Column("version", sa.String(100), primary_key=True),
        sa.Column("text", sa.Text(), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            ondelete="RESTRICT",
            name="fk_customer_consent_versions_project",
        ),
    )
    op.execute("""
        CREATE FUNCTION reject_customer_consent_update() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'customer consent versions are immutable';
        END;
        $$
    """)
    op.execute("""
        CREATE TRIGGER customer_consent_immutable
        BEFORE UPDATE ON customer_consent_versions
        FOR EACH ROW EXECUTE FUNCTION reject_customer_consent_update()
    """)
    op.create_table(
        "customer_contact_collections",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("project_id", sa.String(100), nullable=False),
        sa.Column("customer_id", sa.String(36), nullable=False),
        sa.Column("identity_id", sa.String(36), nullable=False),
        sa.Column("channel_id", sa.String(100), nullable=False),
        sa.Column("session_id", sa.String(100), nullable=False),
        sa.Column("dialog_generation", sa.Integer(), nullable=False),
        sa.Column("schema_version", sa.String(30), nullable=False),
        sa.Column("schema_revision", sa.Integer(), nullable=False),
        sa.Column("consent_version", sa.String(100), nullable=False),
        sa.Column("status", sa.String(20), nullable=False),
        sa.Column("next_field", sa.String(20)),
        sa.Column("accepted_values", postgresql.JSONB(), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("context_nonce", sa.String(36), nullable=False),
        sa.Column("context_expires_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.UniqueConstraint("project_id", "id", name="uq_customer_collections_project_id"),
        sa.ForeignKeyConstraint(
            ["project_id", "customer_id"],
            ["customers.project_id", "customers.id"],
            ondelete="RESTRICT",
            name="fk_customer_collections_customer",
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "identity_id", "customer_id"],
            [
                "customer_identities.project_id",
                "customer_identities.id",
                "customer_identities.customer_id",
            ],
            ondelete="RESTRICT",
            name="fk_customer_collections_identity",
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "session_id", "channel_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id", "dialog_sessions.channel_id"],
            ondelete="RESTRICT",
            name="fk_customer_collections_dialog",
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "consent_version"],
            ["customer_consent_versions.project_id", "customer_consent_versions.version"],
            ondelete="RESTRICT",
            name="fk_customer_collections_consent",
        ),
        sa.CheckConstraint("revision >= 1", name="ck_customer_collections_revision"),
        sa.CheckConstraint("schema_revision >= 1", name="ck_customer_collections_schema_revision"),
        sa.CheckConstraint("dialog_generation >= 0", name="ck_customer_collections_generation"),
        sa.CheckConstraint(
            "status IN ('pending', 'collecting', 'completed')",
            name="ck_customer_collections_status",
        ),
        sa.CheckConstraint(
            "next_field IS NULL OR next_field IN ('name', 'phone', 'email', 'consent')",
            name="ck_customer_collections_next_field",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(accepted_values) = 'object'",
            name="ck_customer_collections_values_object",
        ),
    )
    op.create_index(
        "uq_customer_collections_pending_identity",
        "customer_contact_collections",
        ["project_id", "identity_id"],
        unique=True,
        postgresql_where=sa.text("status <> 'completed'"),
    )


def downgrade():
    op.drop_table("customer_contact_collections")
    op.drop_table("customer_consent_versions")
    op.execute("DROP FUNCTION reject_customer_consent_update()")
    op.drop_constraint("uq_customer_identities_card", "customer_identities", type_="unique")
