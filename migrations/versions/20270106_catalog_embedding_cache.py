"""Persist catalog vectors atomically with paid usage settlement."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "20270106_catalog_embedding_cache"
down_revision = "20270105_shared_embedding"
branch_labels = None
depends_on = None


def upgrade():
    op.create_table(
        "catalog_embedding_cache",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("project_id", sa.String(100), nullable=False),
        sa.Column("product_id", sa.String(36), nullable=False),
        sa.Column("cache_key", sa.String(64), nullable=False),
        sa.Column("search_text_hash", sa.String(64), nullable=False),
        sa.Column("model_id", sa.String(255), nullable=False),
        sa.Column("model_version", sa.Integer(), nullable=False),
        sa.Column("dimension", sa.Integer(), nullable=False),
        sa.Column("text_preparation_version", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("operation_id", sa.String(200)),
        sa.Column("vector", postgresql.JSONB()),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.UniqueConstraint("project_id", "id", name="uq_catalog_embedding_cache_project_id"),
        sa.UniqueConstraint("project_id", "cache_key", name="uq_catalog_embedding_cache_key"),
        sa.ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_catalog_embedding_cache_project",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "product_id"],
            ["products.project_id", "products.id"],
            name="fk_catalog_embedding_product",
            ondelete="RESTRICT",
        ),
        sa.ForeignKeyConstraint(
            ["model_id", "model_version"],
            ["llm_models.model_id", "llm_models.version"],
            name="fk_catalog_embedding_model",
            ondelete="RESTRICT",
        ),
        sa.CheckConstraint(
            "status IN ('pending','calling','ready','invalid')", name="ck_catalog_embedding_status"
        ),
        sa.CheckConstraint(
            "dimension > 0 AND model_version > 0 AND text_preparation_version > 0",
            name="ck_catalog_embedding_identity",
        ),
        sa.CheckConstraint(
            "(status = 'ready') = (vector IS NOT NULL)", name="ck_catalog_embedding_result"
        ),
    )
    op.create_index(
        "ix_catalog_embedding_operation", "catalog_embedding_cache", ["project_id", "operation_id"]
    )
    op.add_column("catalog_generations", sa.Column("executor_job_id", sa.String(36)))


def downgrade():
    op.drop_column("catalog_generations", "executor_job_id")
    op.drop_table("catalog_embedding_cache")
