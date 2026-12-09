"""Add typed agent, scenario, and skill templates."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "20261226_typed_templates"
down_revision = "20261225_llm_node_cursor"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "scenario_templates",
        sa.Column(
            "template_type",
            sa.String(length=16),
            server_default=sa.text("'scenario'"),
            nullable=False,
        ),
    )
    op.create_check_constraint(
        "ck_scenario_templates_template_type",
        "scenario_templates",
        "template_type IN ('agent', 'scenario', 'skill')",
    )

    op.add_column(
        "scenario_template_versions",
        sa.Column(
            "template_type",
            sa.String(length=16),
            server_default=sa.text("'scenario'"),
            nullable=False,
        ),
    )
    op.create_check_constraint(
        "ck_scenario_template_versions_template_type",
        "scenario_template_versions",
        "template_type IN ('agent', 'scenario', 'skill')",
    )

    op.add_column(
        "scenario_template_installations",
        sa.Column(
            "template_type",
            sa.String(length=16),
            server_default=sa.text("'scenario'"),
            nullable=False,
        ),
    )
    op.add_column(
        "scenario_template_installations",
        sa.Column(
            "copied_entity_ids",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
    )
    op.create_check_constraint(
        "ck_scenario_template_installations_template_type",
        "scenario_template_installations",
        "template_type IN ('agent', 'scenario', 'skill')",
    )
    op.create_check_constraint(
        "ck_scenario_template_installations_entity_ids_array",
        "scenario_template_installations",
        "jsonb_typeof(copied_entity_ids) = 'array'",
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_scenario_template_installations_entity_ids_array",
        "scenario_template_installations",
        type_="check",
    )
    op.drop_constraint(
        "ck_scenario_template_installations_template_type",
        "scenario_template_installations",
        type_="check",
    )
    op.drop_column("scenario_template_installations", "copied_entity_ids")
    op.drop_column("scenario_template_installations", "template_type")

    op.drop_constraint(
        "ck_scenario_template_versions_template_type",
        "scenario_template_versions",
        type_="check",
    )
    op.drop_column("scenario_template_versions", "template_type")

    op.drop_constraint(
        "ck_scenario_templates_template_type",
        "scenario_templates",
        type_="check",
    )
    op.drop_column("scenario_templates", "template_type")
