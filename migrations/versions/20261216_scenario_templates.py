"""Add scenario templates, versions, and installation lineage."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "20261216_scenario_templates"
down_revision = "20261215_agent_draft_layout"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "scenario_templates",
        sa.Column("id", sa.String(length=36), nullable=False),
        sa.Column("scope", sa.String(length=16), nullable=False),
        sa.Column("project_id", sa.String(length=100), nullable=True),
        sa.Column("name", sa.String(length=200), nullable=False),
        sa.Column("description", sa.Text(), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column(
            "updated_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "scope IN ('platform', 'project')",
            name="ck_scenario_templates_scope",
        ),
        sa.CheckConstraint(
            "(scope = 'platform' AND project_id IS NULL) "
            "OR (scope = 'project' AND project_id IS NOT NULL)",
            name="ck_scenario_templates_scope_project",
        ),
        sa.ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_scenario_templates_project",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
    )
    op.create_index(
        "ix_scenario_templates_project_id",
        "scenario_templates",
        ["project_id"],
        unique=False,
    )
    op.create_table(
        "scenario_template_versions",
        sa.Column("id", sa.String(length=36), nullable=False),
        sa.Column("template_id", sa.String(length=36), nullable=False),
        sa.Column("version", sa.Integer(), nullable=False),
        sa.Column(
            "scenario_graph",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
        ),
        sa.Column(
            "kind",
            sa.String(length=16),
            server_default=sa.text("'single'"),
            nullable=False,
        ),
        sa.Column(
            "status",
            sa.String(length=16),
            server_default=sa.text("'draft'"),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("published_at", sa.DateTime(timezone=True), nullable=True),
        sa.CheckConstraint(
            "version > 0",
            name="ck_scenario_template_versions_version_positive",
        ),
        sa.CheckConstraint(
            "kind IN ('single', 'bundle')",
            name="ck_scenario_template_versions_kind",
        ),
        sa.CheckConstraint(
            "status IN ('draft', 'published')",
            name="ck_scenario_template_versions_status",
        ),
        sa.CheckConstraint(
            "jsonb_typeof(scenario_graph) = 'object'",
            name="ck_scenario_template_versions_graph_object",
        ),
        sa.ForeignKeyConstraint(
            ["template_id"],
            ["scenario_templates.id"],
            name="fk_scenario_template_versions_template",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id"),
        sa.UniqueConstraint(
            "template_id",
            "version",
            name="uq_scenario_template_versions_template_version",
        ),
    )
    op.create_index(
        "ix_scenario_template_versions_template_id",
        "scenario_template_versions",
        ["template_id"],
        unique=False,
    )
    op.create_table(
        "scenario_template_installations",
        sa.Column("installation_id", sa.String(length=36), nullable=False),
        sa.Column("project_id", sa.String(length=100), nullable=False),
        sa.Column("agent_id", sa.String(length=36), nullable=False),
        sa.Column("source_template_id", sa.String(length=36), nullable=False),
        sa.Column("source_version", sa.Integer(), nullable=False),
        sa.Column(
            "copied_scenario_ids",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
        sa.Column(
            "installed_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "jsonb_typeof(copied_scenario_ids) = 'array'",
            name="ck_scenario_template_installations_scenario_ids_array",
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "agent_id"],
            ["agent_drafts.project_id", "agent_drafts.agent_id"],
            name="fk_scenario_template_installations_draft",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["source_template_id", "source_version"],
            ["scenario_template_versions.template_id", "scenario_template_versions.version"],
            name="fk_scenario_template_installations_version",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("installation_id"),
    )
    op.create_index(
        "ix_scenario_template_installations_project_agent",
        "scenario_template_installations",
        ["project_id", "agent_id"],
        unique=False,
    )
    op.create_index(
        "ix_scenario_template_installations_source",
        "scenario_template_installations",
        ["source_template_id", "source_version"],
        unique=False,
    )
    op.execute(
        sa.text(
            "CREATE FUNCTION prevent_published_scenario_template_version_mutation() "
            "RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN "
            "IF OLD.status = 'published' THEN "
            "RAISE EXCEPTION 'Published scenario template versions are immutable'; "
            "END IF; "
            "IF TG_OP = 'DELETE' THEN RETURN OLD; END IF; "
            "RETURN NEW; END; $$"
        )
    )
    op.execute(
        sa.text(
            "CREATE TRIGGER trg_scenario_template_versions_immutable "
            "BEFORE UPDATE OR DELETE ON scenario_template_versions "
            "FOR EACH ROW EXECUTE FUNCTION "
            "prevent_published_scenario_template_version_mutation()"
        )
    )


def downgrade() -> None:
    op.execute(
        sa.text(
            "DROP TRIGGER trg_scenario_template_versions_immutable ON scenario_template_versions"
        )
    )
    op.execute(sa.text("DROP FUNCTION prevent_published_scenario_template_version_mutation()"))
    op.drop_index(
        "ix_scenario_template_installations_source",
        table_name="scenario_template_installations",
    )
    op.drop_index(
        "ix_scenario_template_installations_project_agent",
        table_name="scenario_template_installations",
    )
    op.drop_table("scenario_template_installations")
    op.drop_index(
        "ix_scenario_template_versions_template_id",
        table_name="scenario_template_versions",
    )
    op.drop_table("scenario_template_versions")
    op.drop_index("ix_scenario_templates_project_id", table_name="scenario_templates")
    op.drop_table("scenario_templates")
