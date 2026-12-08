"""Add verified runtime projections for immutable agent releases.

Revision ID: 20261223_runtime_projections
Revises: 20261222_tenant_secrets_cursor
"""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "20261223_runtime_projections"
down_revision = "20261222_tenant_secrets_cursor"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        UPDATE agent_drafts
        SET config = jsonb_set(
            config,
            '{scenario_graph,schema_version}',
            '2'::jsonb,
            true
        )
        WHERE jsonb_typeof(config -> 'scenario_graph') = 'object'
          AND config -> 'scenario_graph' ->> 'schema_version' = '1'
        """
    )
    op.create_table(
        "agent_release_runtime_projections",
        sa.Column("release_id", sa.String(length=36), nullable=False),
        sa.Column("project_id", sa.String(length=100), nullable=False),
        sa.Column("agent_id", sa.String(length=36), nullable=False),
        sa.Column("target_schema_version", sa.Integer(), nullable=False),
        sa.Column("source_snapshot_hash", sa.String(length=64), nullable=False),
        sa.Column("projection", postgresql.JSONB(astext_type=sa.Text()), nullable=True),
        sa.Column("migration_chain", postgresql.JSONB(astext_type=sa.Text()), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column("diagnostic_code", sa.String(length=100), nullable=True),
        sa.Column("diagnostic_message", sa.Text(), nullable=True),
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
            "status IN ('valid', 'failed')",
            name="ck_agent_release_runtime_projections_status",
        ),
        sa.CheckConstraint(
            "target_schema_version > 0",
            name="ck_agent_release_runtime_projections_version_positive",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(projection) = 'object' OR projection IS NULL",
            name="ck_agent_release_runtime_projections_projection_object",
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "agent_id", "release_id"],
            ["agent_releases.project_id", "agent_releases.agent_id", "agent_releases.id"],
            name="fk_agent_release_runtime_projections_release",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint(
            "release_id",
            "target_schema_version",
            name="pk_agent_release_runtime_projections",
        ),
    )
    op.create_index(
        "ix_agent_release_runtime_projections_project_status",
        "agent_release_runtime_projections",
        ["project_id", "status"],
    )
    op.execute(
        """
        CREATE FUNCTION prevent_agent_release_runtime_projection_mutation()
        RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP = 'UPDATE'
               AND OLD.status = 'failed'
               AND NEW.status = 'valid' THEN
                RETURN NEW;
            END IF;
            RAISE EXCEPTION 'Agent release runtime projections are immutable';
        END;
        $$
        """
    )
    op.execute(
        """
        CREATE TRIGGER trg_agent_release_runtime_projections_immutable
        BEFORE UPDATE OR DELETE ON agent_release_runtime_projections
        FOR EACH ROW
        EXECUTE FUNCTION prevent_agent_release_runtime_projection_mutation()
        """
    )


def downgrade() -> None:
    op.execute(
        "DROP TRIGGER IF EXISTS trg_agent_release_runtime_projections_immutable "
        "ON agent_release_runtime_projections"
    )
    op.execute(
        "DROP FUNCTION IF EXISTS prevent_agent_release_runtime_projection_mutation()"
    )
    op.drop_index(
        "ix_agent_release_runtime_projections_project_status",
        table_name="agent_release_runtime_projections",
    )
    op.drop_table("agent_release_runtime_projections")
    op.execute(
        """
        DO $$
        BEGIN
            IF EXISTS (
                SELECT 1
                FROM agent_drafts
                WHERE jsonb_path_exists(
                    config,
                    '$.scenario_graph.scenarios[*].nodes[*] ? (@.type == "llm")'
                )
            ) THEN
                RAISE EXCEPTION
                    'Cannot downgrade drafts that contain scenario_graph v2 LLM nodes';
            END IF;
        END;
        $$;
        """
    )
    op.execute(
        """
        UPDATE agent_drafts
        SET config = jsonb_set(
            config,
            '{scenario_graph,schema_version}',
            '1'::jsonb,
            true
        )
        WHERE jsonb_typeof(config -> 'scenario_graph') = 'object'
          AND config -> 'scenario_graph' ->> 'schema_version' = '2'
        """
    )
