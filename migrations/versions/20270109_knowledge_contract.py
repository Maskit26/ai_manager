"""Add document metadata and project RAG settings for Part 8 step 1."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "20270109_knowledge_contract"
down_revision = "20270108_search_lifecycle"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("kb_documents", sa.Column("format", sa.String(10)))
    op.add_column("kb_documents", sa.Column("size_bytes", sa.BigInteger()))
    op.add_column("kb_documents", sa.Column("checksum_sha256", sa.String(64)))
    op.add_column("kb_documents", sa.Column("storage_key", sa.String(1000)))
    op.add_column("kb_documents", sa.Column("error_code", sa.String(100)))
    op.add_column("kb_documents", sa.Column("operation_id", sa.String(36)))
    op.add_column("kb_documents", sa.Column("source_metadata", postgresql.JSONB(), nullable=False, server_default=sa.text("'{}'::jsonb")))
    op.create_check_constraint("ck_kb_documents_format", "kb_documents", "format IN ('pdf', 'docx', 'txt')")
    op.create_check_constraint("ck_kb_documents_size_nonnegative", "kb_documents", "size_bytes >= 0")

    op.add_column("project_knowledge_settings", sa.Column("rag_mode", sa.String(20), nullable=False, server_default="auto"))
    op.add_column("project_knowledge_settings", sa.Column("search_type", sa.String(20), nullable=False, server_default="vector"))
    op.add_column("project_knowledge_settings", sa.Column("relevance_threshold", sa.Float(), nullable=False, server_default="0.7"))
    op.add_column("project_knowledge_settings", sa.Column("max_chunks", sa.Integer(), nullable=False, server_default="5"))
    op.add_column("project_knowledge_settings", sa.Column("max_chunk_chars", sa.Integer(), nullable=False, server_default="1200"))
    op.add_column("project_knowledge_settings", sa.Column("token_budget", sa.Integer(), nullable=False, server_default="4000"))
    op.create_check_constraint("ck_project_knowledge_settings_rag_mode", "project_knowledge_settings", "rag_mode IN ('always', 'auto', 'on_demand')")
    op.create_check_constraint("ck_project_knowledge_settings_search_type", "project_knowledge_settings", "search_type IN ('vector', 'keyword', 'hybrid')")
    op.create_check_constraint("ck_project_knowledge_settings_relevance_threshold", "project_knowledge_settings", "relevance_threshold >= 0 AND relevance_threshold <= 1")
    op.create_check_constraint("ck_project_knowledge_settings_max_chunks", "project_knowledge_settings", "max_chunks > 0 AND max_chunks <= 5")
    op.create_check_constraint("ck_project_knowledge_settings_max_chunk_chars", "project_knowledge_settings", "max_chunk_chars > 0 AND max_chunk_chars <= 1200")
    op.create_check_constraint("ck_project_knowledge_settings_token_budget", "project_knowledge_settings", "token_budget > 0 AND token_budget <= 4000")


def downgrade():
    for constraint in (
        "ck_project_knowledge_settings_token_budget",
        "ck_project_knowledge_settings_max_chunk_chars",
        "ck_project_knowledge_settings_max_chunks",
        "ck_project_knowledge_settings_relevance_threshold",
        "ck_project_knowledge_settings_search_type",
        "ck_project_knowledge_settings_rag_mode",
    ):
        op.drop_constraint(constraint, "project_knowledge_settings", type_="check")
    for column in ("token_budget", "max_chunk_chars", "max_chunks", "relevance_threshold", "search_type", "rag_mode"):
        op.drop_column("project_knowledge_settings", column)
    op.drop_constraint("ck_kb_documents_size_nonnegative", "kb_documents", type_="check")
    op.drop_constraint("ck_kb_documents_format", "kb_documents", type_="check")
    for column in ("source_metadata", "operation_id", "error_code", "storage_key", "checksum_sha256", "size_bytes", "format"):
        op.drop_column("kb_documents", column)
