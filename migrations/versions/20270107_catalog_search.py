"""Index scoped catalog reads and paid search admission."""

import sqlalchemy as sa
from alembic import op

revision = "20270107_catalog_search"
down_revision = "20270106_catalog_embedding_cache"
branch_labels = None
depends_on = None


def upgrade():
    # Fail quickly instead of waiting indefinitely behind a running import transaction.
    op.execute("SET LOCAL lock_timeout = '5s'")
    op.create_table(
        "catalog_search_rate_limits",
        sa.Column("project_id", sa.String(100), primary_key=True),
        sa.Column("user_id", sa.Text(), primary_key=True),
        sa.Column("window_started_at", sa.DateTime(timezone=True), nullable=False),
        sa.Column("request_count", sa.Integer(), nullable=False),
        sa.ForeignKeyConstraint(["project_id"], ["projects.id"], ondelete="RESTRICT"),
        sa.ForeignKeyConstraint(["user_id"], ["users.id"], ondelete="CASCADE"),
        sa.CheckConstraint("request_count BETWEEN 1 AND 60", name="ck_catalog_search_rate_count"),
    )
    op.create_index(
        "ix_products_scope_sku_lower",
        "products",
        ["project_id", "source_id", sa.text("lower(sku)")],
        postgresql_where=sa.text("status = 'active'"),
    )
    op.create_index("ix_products_scope_cursor", "products", ["project_id", "source_id", "id"])
    op.create_index(
        "ix_background_jobs_project_kind_time",
        "background_jobs",
        ["project_id", "kind", "created_at"],
    )


def downgrade():
    op.drop_table("catalog_search_rate_limits")
    op.drop_index("ix_background_jobs_project_kind_time", table_name="background_jobs")
    op.drop_index("ix_products_scope_cursor", table_name="products")
    op.drop_index("ix_products_scope_sku_lower", table_name="products")
