"""Add project knowledge settings and index generations.

Revision ID: 20261231_knowledge
Revises: 20261230_zero_dancoin
"""

from alembic import op
import sqlalchemy as sa


revision = "20261231_knowledge"
down_revision = "20261230_zero_dancoin"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.create_table(
        "knowledge_generations",
        sa.Column("id", sa.String(length=36), nullable=False),
        sa.Column("project_id", sa.String(length=100), nullable=False),
        sa.Column("model_id", sa.String(length=255), nullable=False),
        sa.Column("model_version", sa.Integer(), nullable=False),
        sa.Column("dimension", sa.Integer(), nullable=False),
        sa.Column("status", sa.String(length=16), nullable=False),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.CheckConstraint(
            "model_version >= 1",
            name="ck_knowledge_generations_model_version_positive",
        ),
        sa.CheckConstraint(
            "dimension > 0",
            name="ck_knowledge_generations_dimension_positive",
        ),
        sa.CheckConstraint(
            "status IN ('building', 'active', 'failed', 'retired')",
            name="ck_knowledge_generations_status",
        ),
        sa.ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_knowledge_generations_project",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint("id", name="pk_knowledge_generations"),
        sa.UniqueConstraint(
            "project_id",
            "id",
            name="uq_knowledge_generations_project_id",
        ),
    )
    op.create_index(
        "ix_knowledge_generations_project_status",
        "knowledge_generations",
        ["project_id", "status"],
        unique=False,
    )
    op.create_table(
        "project_knowledge_settings",
        sa.Column("project_id", sa.String(length=36), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column("embedding_model_id", sa.String(length=255), nullable=True),
        sa.Column("active_generation_id", sa.String(length=36), nullable=True),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.text("now()"),
            nullable=False,
        ),
        sa.Column("created_by", sa.String(length=36), nullable=True),
        sa.CheckConstraint(
            "revision >= 1",
            name="ck_project_knowledge_settings_revision_positive",
        ),
        sa.ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_project_knowledge_settings_project",
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "active_generation_id"],
            ["knowledge_generations.project_id", "knowledge_generations.id"],
            name="fk_project_knowledge_settings_active_generation",
            ondelete="RESTRICT",
        ),
        sa.PrimaryKeyConstraint(
            "project_id",
            "revision",
            name="pk_project_knowledge_settings",
        ),
    )
    op.add_column(
        "kb_chunks",
        sa.Column("generation_id", sa.String(length=36), nullable=True),
    )
    op.drop_constraint(
        "uq_kb_chunks_document_index",
        "kb_chunks",
        type_="unique",
    )
    op.create_foreign_key(
        "fk_kb_chunks_generation_project",
        "kb_chunks",
        "knowledge_generations",
        ["project_id", "generation_id"],
        ["project_id", "id"],
        ondelete="RESTRICT",
    )
    op.create_index(
        "uq_kb_chunks_legacy_document_index",
        "kb_chunks",
        ["project_id", "document_id", "chunk_index"],
        unique=True,
        postgresql_where=sa.text("generation_id IS NULL"),
    )
    op.create_index(
        "uq_kb_chunks_generation_index",
        "kb_chunks",
        ["project_id", "document_id", "generation_id", "chunk_index"],
        unique=True,
        postgresql_where=sa.text("generation_id IS NOT NULL"),
    )
    op.create_index(
        "ix_kb_chunks_generation",
        "kb_chunks",
        ["project_id", "generation_id"],
        unique=False,
    )


def downgrade() -> None:
    op.drop_index("ix_kb_chunks_generation", table_name="kb_chunks")
    op.drop_index("uq_kb_chunks_generation_index", table_name="kb_chunks")
    op.drop_index("uq_kb_chunks_legacy_document_index", table_name="kb_chunks")
    op.drop_constraint(
        "fk_kb_chunks_generation_project",
        "kb_chunks",
        type_="foreignkey",
    )
    op.create_unique_constraint(
        "uq_kb_chunks_document_index",
        "kb_chunks",
        ["project_id", "document_id", "chunk_index"],
    )
    op.drop_column("kb_chunks", "generation_id")
    op.drop_table("project_knowledge_settings")
    op.drop_index(
        "ix_knowledge_generations_project_status",
        table_name="knowledge_generations",
    )
    op.drop_table("knowledge_generations")
