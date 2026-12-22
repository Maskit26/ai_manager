"""Persist deterministic text hashes and source coordinates for knowledge chunks."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects.postgresql import JSONB

revision = "20270111_knowledge_chunks"
down_revision = "20270110_shared_uploads"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("kb_chunks", sa.Column("content_hash", sa.String(64)))
    op.add_column(
        "kb_chunks",
        sa.Column(
            "source_metadata", JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")
        ),
    )
    op.create_check_constraint(
        "ck_kb_chunks_content_hash",
        "kb_chunks",
        "content_hash IS NULL OR content_hash ~ '^[0-9a-f]{64}$'",
    )


def downgrade():
    op.drop_constraint("ck_kb_chunks_content_hash", "kb_chunks", type_="check")
    op.drop_column("kb_chunks", "source_metadata")
    op.drop_column("kb_chunks", "content_hash")
