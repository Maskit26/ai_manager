"""Track KB search write receipts for safe cross-generation project erasure."""

import sqlalchemy as sa
from alembic import op

revision = "20270108_search_lifecycle"
down_revision = "20270107_catalog_search"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("SET LOCAL lock_timeout = '5s'")
    for table in ("catalog_generations", "knowledge_generations"):
        op.add_column(table, sa.Column("search_checked_at", sa.DateTime(timezone=True)))
        op.add_column(
            table,
            sa.Column(
                "search_integrity_status", sa.String(20), nullable=False, server_default="unknown"
            ),
        )
        op.add_column(table, sa.Column("search_integrity_error", sa.String(100)))
    op.create_table(
        "knowledge_index_operations",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("project_id", sa.String(100), nullable=False),
        sa.Column("generation_id", sa.String(36), nullable=False),
        sa.Column("operation_key", sa.String(200), nullable=False),
        sa.Column("index_name", sa.String(255), nullable=False),
        sa.Column("request_hash", sa.String(64), nullable=False),
        sa.Column("status", sa.String(20), nullable=False),
        sa.Column("task_uid", sa.BigInteger()),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column(
            "updated_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.UniqueConstraint("project_id", "id", name="uq_knowledge_index_operations_project_id"),
        sa.UniqueConstraint("project_id", "operation_key", name="uq_knowledge_index_operation"),
        sa.ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            ondelete="RESTRICT",
            name="fk_knowledge_index_operations_project",
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "generation_id"],
            ["knowledge_generations.project_id", "knowledge_generations.id"],
            ondelete="RESTRICT",
        ),
        sa.CheckConstraint(
            "status IN ('submitting','enqueued','succeeded','failed','ambiguous')",
            name="ck_knowledge_index_operation_status",
        ),
        sa.CheckConstraint("task_uid IS NULL OR task_uid >= 0", name="ck_knowledge_index_task"),
        sa.CheckConstraint("request_hash ~ '^[0-9a-f]{64}$'", name="ck_knowledge_index_hash"),
        sa.CheckConstraint(
            "status NOT IN ('enqueued','succeeded') OR task_uid IS NOT NULL",
            name="ck_knowledge_index_receipt",
        ),
    )
    op.create_index(
        "ix_knowledge_index_project_status", "knowledge_index_operations", ["project_id", "status"]
    )


def downgrade():
    op.drop_table("knowledge_index_operations")
    for table in ("catalog_generations", "knowledge_generations"):
        for column in ("search_integrity_error", "search_integrity_status", "search_checked_at"):
            op.drop_column(table, column)
