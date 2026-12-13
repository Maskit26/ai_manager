"""Add safe knowledge reindex generation state."""

from __future__ import annotations

import sqlalchemy as sa
from alembic import op

revision = "20270101_knowledge_reindex"
down_revision = "20261231_knowledge"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.drop_constraint(
        "ck_knowledge_generations_dimension_positive",
        "knowledge_generations",
        type_="check",
    )
    op.alter_column(
        "knowledge_generations",
        "dimension",
        existing_type=sa.Integer(),
        nullable=True,
    )
    op.create_check_constraint(
        "ck_knowledge_generations_dimension_positive",
        "knowledge_generations",
        "dimension IS NULL OR dimension > 0",
    )
    op.drop_constraint(
        "ck_knowledge_generations_status",
        "knowledge_generations",
        type_="check",
    )
    op.create_check_constraint(
        "ck_knowledge_generations_status",
        "knowledge_generations",
        "status IN ('building', 'active', 'failed', 'retired', 'cancelled')",
    )
    op.add_column(
        "knowledge_generations",
        sa.Column("total_chunks", sa.Integer(), server_default="0", nullable=False),
    )
    op.add_column(
        "knowledge_generations",
        sa.Column("indexed_chunks", sa.Integer(), server_default="0", nullable=False),
    )
    op.add_column(
        "knowledge_generations",
        sa.Column(
            "cancel_requested",
            sa.Boolean(),
            server_default=sa.text("false"),
            nullable=False,
        ),
    )
    op.add_column(
        "knowledge_generations",
        sa.Column("error_code", sa.String(length=100), nullable=True),
    )
    op.add_column(
        "knowledge_generations",
        sa.Column("completed_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.create_index(
        "uq_knowledge_generations_one_active_per_project",
        "knowledge_generations",
        ["project_id"],
        unique=True,
        postgresql_where=sa.text("status = 'active'"),
    )


def downgrade() -> None:
    op.drop_index(
        "uq_knowledge_generations_one_active_per_project",
        table_name="knowledge_generations",
    )
    op.drop_column("knowledge_generations", "completed_at")
    op.drop_column("knowledge_generations", "error_code")
    op.drop_column("knowledge_generations", "cancel_requested")
    op.drop_column("knowledge_generations", "indexed_chunks")
    op.drop_column("knowledge_generations", "total_chunks")
    op.drop_constraint(
        "ck_knowledge_generations_status",
        "knowledge_generations",
        type_="check",
    )
    op.create_check_constraint(
        "ck_knowledge_generations_status",
        "knowledge_generations",
        "status IN ('building', 'active', 'failed', 'retired')",
    )
    op.drop_constraint(
        "ck_knowledge_generations_dimension_positive",
        "knowledge_generations",
        type_="check",
    )
    op.create_check_constraint(
        "ck_knowledge_generations_dimension_positive",
        "knowledge_generations",
        "dimension > 0",
    )
    op.alter_column(
        "knowledge_generations",
        "dimension",
        existing_type=sa.Integer(),
        nullable=False,
    )
