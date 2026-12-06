"""Add tenant-scoped secrets and per-operator dialog read cursors.

Revision ID: 20261222_tenant_secrets_read_cursors
Revises: 20261221_test_chat_events
"""

from uuid import uuid4

from alembic import op
import sqlalchemy as sa


revision = "20261222_tenant_secrets_cursor"
down_revision = "20261221_test_chat_events"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "tenant_secrets",
        sa.Column("id", sa.String(length=36), nullable=False),
        sa.Column("account_id", sa.String(length=36), nullable=False),
        sa.Column("provider", sa.String(length=32), nullable=False),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("encrypted_value", sa.Text(), nullable=False),
        sa.Column("encryption_context", sa.String(length=512), nullable=False),
        sa.Column(
            "value_format",
            sa.String(length=16),
            server_default="json",
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.CheckConstraint(
            "value_format IN ('json', 'scalar')",
            name="ck_tenant_secrets_value_format",
        ),
        sa.ForeignKeyConstraint(
            ["account_id"],
            ["accounts.id"],
            name="fk_tenant_secrets_account_id_accounts",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_tenant_secrets"),
        sa.UniqueConstraint(
            "account_id",
            "provider",
            "name",
            name="uq_tenant_secrets_account_provider_name",
        ),
    )
    op.create_index(
        "ix_tenant_secrets_account_provider",
        "tenant_secrets",
        ["account_id", "provider"],
    )

    op.add_column(
        "channels",
        sa.Column(
            "provider",
            sa.String(length=32),
            server_default=sa.text("'max'"),
            nullable=False,
        ),
    )
    op.add_column(
        "channels", sa.Column("credential_secret_id", sa.String(length=36), nullable=True)
    )
    op.add_column(
        "channels", sa.Column("webhook_secret_id", sa.String(length=36), nullable=True)
    )
    op.create_foreign_key(
        "fk_channels_credential_secret_id_tenant_secrets",
        "channels",
        "tenant_secrets",
        ["credential_secret_id"],
        ["id"],
        ondelete="SET NULL",
    )
    op.create_foreign_key(
        "fk_channels_webhook_secret_id_tenant_secrets",
        "channels",
        "tenant_secrets",
        ["webhook_secret_id"],
        ["id"],
        ondelete="SET NULL",
    )

    bind = op.get_bind()
    existing_channels = bind.execute(
        sa.text(
            """
            SELECT c.project_id, c.channel_id, p.account_id,
                   c.max_bot_access_token_encrypted,
                   c.max_webhook_secret_encrypted
            FROM channels AS c
            JOIN projects AS p ON p.id = c.project_id
            """
        )
    ).mappings()
    for channel in existing_channels:
        for column, secret_name, context, reference_column in (
            (
                "max_bot_access_token_encrypted",
                "max-bot-access-token",
                "max-bot-access-token",
                "credential_secret_id",
            ),
            (
                "max_webhook_secret_encrypted",
                "max-webhook-secret",
                "max-webhook-secret",
                "webhook_secret_id",
            ),
        ):
            encrypted_value = channel[column]
            if encrypted_value is None:
                continue
            secret_id = str(uuid4())
            name = (
                f"channel:{channel['project_id']}:{channel['channel_id']}:{secret_name}"
            )
            encryption_context = (
                f"channel:{channel['project_id']}:{channel['channel_id']}:{context}"
            )
            bind.execute(
                sa.text(
                    """
                    INSERT INTO tenant_secrets
                        (id, account_id, provider, name, encrypted_value,
                         encryption_context, value_format)
                    VALUES
                        (:id, :account_id, 'max', :name, :encrypted_value,
                         :encryption_context, 'scalar')
                    """
                ),
                {
                    "id": secret_id,
                    "account_id": channel["account_id"],
                    "name": name,
                    "encrypted_value": encrypted_value,
                    "encryption_context": encryption_context,
                },
            )
            bind.execute(
                sa.text(
                    f"""
                    UPDATE channels
                    SET {reference_column} = :secret_id
                    WHERE project_id = :project_id AND channel_id = :channel_id
                    """
                ),
                {
                    "secret_id": secret_id,
                    "project_id": channel["project_id"],
                    "channel_id": channel["channel_id"],
                },
            )

    op.create_table(
        "dialog_operator_read_cursors",
        sa.Column("id", sa.String(length=36), nullable=False),
        sa.Column("account_id", sa.String(length=36), nullable=False),
        sa.Column("project_id", sa.String(length=100), nullable=False),
        sa.Column("session_id", sa.String(length=100), nullable=False),
        sa.Column("membership_id", sa.String(length=36), nullable=False),
        sa.Column("last_message_id", sa.String(length=36), nullable=True),
        sa.Column(
            "last_read_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "account_id"],
            ["projects.id", "projects.account_id"],
            name="fk_dialog_operator_read_cursors_project_account",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "session_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id"],
            name="fk_dialog_operator_read_cursors_dialog",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["membership_id", "account_id"],
            ["account_memberships.id", "account_memberships.account_id"],
            name="fk_dialog_operator_read_cursors_membership",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_dialog_operator_read_cursors"),
        sa.UniqueConstraint(
            "membership_id",
            "session_id",
            name="uq_dialog_operator_read_cursors_membership_session",
        ),
    )
    op.create_index(
        "ix_dialog_operator_read_cursors_project_dialog",
        "dialog_operator_read_cursors",
        ["project_id", "session_id"],
    )


def downgrade() -> None:
    op.drop_index(
        "ix_dialog_operator_read_cursors_project_dialog",
        table_name="dialog_operator_read_cursors",
    )
    op.drop_table("dialog_operator_read_cursors")
    op.drop_constraint(
        "fk_channels_webhook_secret_id_tenant_secrets",
        "channels",
        type_="foreignkey",
    )
    op.drop_constraint(
        "fk_channels_credential_secret_id_tenant_secrets",
        "channels",
        type_="foreignkey",
    )
    op.drop_column("channels", "webhook_secret_id")
    op.drop_column("channels", "credential_secret_id")
    op.drop_column("channels", "provider")
    op.drop_index("ix_tenant_secrets_account_provider", table_name="tenant_secrets")
    op.drop_table("tenant_secrets")
