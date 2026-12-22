"""Freeze knowledge inputs and persist paid embedding results before search writes."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "20270112_knowledge_lifecycle"
down_revision = "20270111_knowledge_chunks"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("knowledge_generations", sa.Column("manifest", postgresql.JSONB(), nullable=True))
    op.add_column(
        "knowledge_generations", sa.Column("maximum_cost", sa.Numeric(24, 8), nullable=True)
    )
    op.add_column(
        "knowledge_generations",
        sa.Column(
            "cost_reservations",
            postgresql.JSONB(),
            nullable=False,
            server_default=sa.text("'{}'::jsonb"),
        ),
    )
    op.create_check_constraint(
        "ck_knowledge_generation_budget",
        "knowledge_generations",
        "maximum_cost IS NULL OR maximum_cost >= 0",
    )
    op.create_table(
        "knowledge_embedding_cache",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("project_id", sa.String(100), nullable=False),
        sa.Column("cache_key", sa.String(64), nullable=False),
        sa.Column("content_hash", sa.String(64), nullable=False),
        sa.Column("model_id", sa.String(255), nullable=False),
        sa.Column("model_version", sa.Integer(), nullable=False),
        sa.Column("dimension", sa.Integer(), nullable=False),
        sa.Column("text_preparation_version", sa.Integer(), nullable=False),
        sa.Column("operation_id", sa.String(200), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("vector", postgresql.JSONB(none_as_null=True), nullable=True),
        sa.UniqueConstraint("project_id", "cache_key", name="uq_knowledge_embedding_cache_key"),
        sa.ForeignKeyConstraint(["project_id"], ["projects.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(
            ["model_id", "model_version"],
            ["llm_models.model_id", "llm_models.version"],
            ondelete="RESTRICT",
        ),
        sa.CheckConstraint(
            "status IN ('pending', 'calling', 'ready', 'invalid')",
            name="ck_knowledge_embedding_status",
        ),
        sa.CheckConstraint(
            "dimension > 0 AND model_version > 0 AND text_preparation_version > 0",
            name="ck_knowledge_embedding_identity",
        ),
        sa.CheckConstraint(
            "(status = 'ready') = (vector IS NOT NULL)", name="ck_knowledge_embedding_result"
        ),
        sa.CheckConstraint("content_hash ~ '^[0-9a-f]{64}$'", name="ck_knowledge_embedding_hash"),
    )
    op.create_index(
        "ix_knowledge_embedding_operation",
        "knowledge_embedding_cache",
        ["project_id", "operation_id"],
    )


def downgrade():
    op.drop_constraint("ck_knowledge_generation_budget", "knowledge_generations", type_="check")
    op.drop_table("knowledge_embedding_cache")
    op.drop_column("knowledge_generations", "cost_reservations")
    op.drop_column("knowledge_generations", "maximum_cost")
    op.drop_column("knowledge_generations", "manifest")
