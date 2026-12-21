"""Generalize existing upload sessions without duplicating transport or stored files."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "20270110_shared_uploads"
down_revision = "20270109_knowledge_contract"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column(
        "catalog_upload_sessions",
        sa.Column("purpose", sa.String(30), nullable=False, server_default="catalog"),
    )
    op.add_column(
        "catalog_upload_sessions",
        sa.Column("metadata_json", JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")),
    )
    op.alter_column("catalog_upload_sessions", "import_id", nullable=True)
    op.drop_constraint("ck_catalog_upload_format", "catalog_upload_sessions", type_="check")
    op.create_check_constraint(
        "ck_catalog_upload_format", "catalog_upload_sessions", "length(format) > 0"
    )
    op.create_check_constraint(
        "ck_upload_purpose_import",
        "catalog_upload_sessions",
        "(purpose = 'catalog') = (import_id IS NOT NULL)",
    )


def downgrade():
    # Refuse data loss: all standalone uploads must be removed explicitly first.
    op.alter_column("catalog_upload_sessions", "import_id", nullable=False)
    op.drop_constraint("ck_upload_purpose_import", "catalog_upload_sessions", type_="check")
    op.drop_constraint("ck_catalog_upload_format", "catalog_upload_sessions", type_="check")
    op.create_check_constraint(
        "ck_catalog_upload_format", "catalog_upload_sessions", "format IN ('csv','xlsx')"
    )
    op.drop_column("catalog_upload_sessions", "metadata_json")
    op.drop_column("catalog_upload_sessions", "purpose")
