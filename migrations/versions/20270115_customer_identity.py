"""Bind real dialog sessions to project-scoped customer cards."""

import sqlalchemy as sa
from alembic import op

revision = "20270115_customer_identity"
down_revision = "20270114_test_chat_cursor"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("dialog_sessions", sa.Column("customer_record_id", sa.String(36), nullable=True))
    op.create_foreign_key(
        "fk_dialog_sessions_project_customer_record",
        "dialog_sessions",
        "customers",
        ["project_id", "customer_record_id"],
        ["project_id", "id"],
        ondelete="RESTRICT",
    )
    op.create_index(
        "ix_dialog_sessions_customer_record",
        "dialog_sessions",
        ["project_id", "customer_record_id"],
    )
    # Historical transport IDs are not card IDs. Link only an existing identity
    # proven by the same project and provider; do not invent consent or profiles.
    op.execute(
        sa.text(
            "UPDATE dialog_sessions AS s SET customer_record_id = i.customer_id "
            "FROM channels AS c, customer_identities AS i "
            "WHERE c.project_id = s.project_id AND c.channel_id = s.channel_id "
            "AND c.provider = 'max' AND i.project_id = s.project_id "
            "AND i.channel_type = c.provider "
            "AND s.customer_id = 'max:' || i.external_user_id "
            "AND i.external_user_id ~ '^[0-9]+$' "
            "AND s.customer_record_id IS NULL"
        )
    )


def downgrade():
    op.drop_index("ix_dialog_sessions_customer_record", table_name="dialog_sessions")
    op.drop_constraint(
        "fk_dialog_sessions_project_customer_record", "dialog_sessions", type_="foreignkey"
    )
    op.drop_column("dialog_sessions", "customer_record_id")
