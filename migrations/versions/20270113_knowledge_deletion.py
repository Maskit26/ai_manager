"""Durable document erasure and ownership of shared knowledge vectors."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "20270113_knowledge_deletion"
down_revision = "20270112_knowledge_lifecycle"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("kb_documents", sa.Column("deleted_at", sa.DateTime(timezone=True)))
    op.create_table(
        "knowledge_document_deletions",
        sa.Column("id", sa.String(36), primary_key=True),
        sa.Column("project_id", sa.String(100), nullable=False),
        sa.Column("source_key", sa.String(255), nullable=False),
        sa.Column("operation_id", sa.String(36), nullable=False),
        sa.Column("manifest", postgresql.JSONB(), nullable=False),
        sa.Column("status", sa.String(16), nullable=False),
        sa.Column("error_code", sa.String(100)),
        sa.Column(
            "created_at", sa.DateTime(timezone=True), nullable=False, server_default=sa.func.now()
        ),
        sa.Column("completed_at", sa.DateTime(timezone=True)),
        sa.UniqueConstraint(
            "project_id", "source_key", name="uq_knowledge_document_deletion_source"
        ),
        sa.UniqueConstraint("operation_id", name="uq_knowledge_document_deletion_operation"),
        sa.ForeignKeyConstraint(["project_id"], ["projects.id"], ondelete="RESTRICT"),
        sa.CheckConstraint(
            "status IN ('pending', 'completed')", name="ck_knowledge_document_deletion_status"
        ),
        sa.CheckConstraint(
            "(status = 'completed') = (completed_at IS NOT NULL)",
            name="ck_knowledge_document_deletion_completed",
        ),
    )
    op.create_index(
        "ix_knowledge_document_deletion_project",
        "knowledge_document_deletions",
        ["project_id", "status"],
    )
    op.create_table(
        "knowledge_embedding_cache_sources",
        sa.Column("project_id", sa.String(100), primary_key=True),
        sa.Column("cache_key", sa.String(64), primary_key=True),
        sa.Column("document_id", sa.String(36), primary_key=True),
        sa.ForeignKeyConstraint(
            ["project_id", "cache_key"],
            ["knowledge_embedding_cache.project_id", "knowledge_embedding_cache.cache_key"],
            ondelete="CASCADE",
        ),
        sa.ForeignKeyConstraint(
            ["project_id", "document_id"],
            ["kb_documents.project_id", "kb_documents.id"],
            ondelete="CASCADE",
        ),
    )
    op.create_index(
        "ix_knowledge_cache_source_document",
        "knowledge_embedding_cache_sources",
        ["project_id", "document_id"],
    )
    op.execute("""
        INSERT INTO knowledge_embedding_cache_sources(project_id, cache_key, document_id)
        SELECT DISTINCT c.project_id, c.cache_key, k.document_id
        FROM knowledge_embedding_cache c JOIN kb_chunks k
          ON k.project_id=c.project_id AND k.content_hash=c.content_hash
        JOIN kb_documents d ON d.project_id=k.project_id AND d.id=k.document_id
        ON CONFLICT DO NOTHING
    """)
    # Never discard a paid result or guess its owner during an upgrade.
    missing = op.get_bind().scalar(
        sa.text("""
        SELECT count(*) FROM knowledge_embedding_cache c
        WHERE c.status IN ('ready','calling') AND NOT EXISTS (
            SELECT 1 FROM knowledge_embedding_cache_sources s
            WHERE s.project_id=c.project_id AND s.cache_key=c.cache_key
        )
    """)
    )
    if missing:
        raise RuntimeError("Knowledge cache ownership requires reconciliation before migration")
    op.execute("""
        CREATE FUNCTION guard_closed_knowledge_document() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP='INSERT' THEN
                IF EXISTS (SELECT 1 FROM knowledge_document_deletions
                           WHERE project_id=NEW.project_id AND source_key=NEW.source_key) THEN
                    RAISE EXCEPTION 'knowledge_document_deleted' USING ERRCODE='23514';
                END IF;
            ELSIF OLD.deleted_at IS NOT NULL AND (
                NEW.deleted_at IS DISTINCT FROM OLD.deleted_at OR NEW.status <> 'archived'
                OR NEW.content IS DISTINCT FROM OLD.content
            ) THEN
                RAISE EXCEPTION 'knowledge_document_deleted' USING ERRCODE='23514';
            END IF;
            RETURN NEW;
        END $$
    """)
    op.execute(
        "CREATE TRIGGER guard_closed_knowledge_document BEFORE INSERT OR UPDATE ON "
        "kb_documents FOR EACH ROW EXECUTE FUNCTION guard_closed_knowledge_document()"
    )
    op.execute("""
        CREATE FUNCTION guard_knowledge_chunk_source() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            PERFORM 1 FROM kb_documents WHERE project_id=NEW.project_id
                AND id=NEW.document_id AND deleted_at IS NULL FOR SHARE;
            IF NOT FOUND THEN
                RAISE EXCEPTION 'knowledge_document_deleted' USING ERRCODE='23514';
            END IF;
            RETURN NEW;
        END $$
    """)
    op.execute(
        "CREATE TRIGGER guard_knowledge_chunk_source BEFORE INSERT ON kb_chunks FOR "
        "EACH ROW EXECUTE FUNCTION guard_knowledge_chunk_source()"
    )
    op.execute("""
        CREATE FUNCTION register_knowledge_chunk_cache_sources()
        RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO knowledge_embedding_cache_sources(project_id, cache_key, document_id)
            SELECT c.project_id, c.cache_key, NEW.document_id
            FROM knowledge_embedding_cache c
            WHERE c.project_id=NEW.project_id AND c.content_hash=NEW.content_hash
            ON CONFLICT DO NOTHING;
            RETURN NEW;
        END $$
    """)
    op.execute(
        "CREATE TRIGGER register_knowledge_chunk_cache_sources AFTER INSERT ON "
        "kb_chunks FOR EACH ROW EXECUTE FUNCTION "
        "register_knowledge_chunk_cache_sources()"
    )
    op.execute("""
        CREATE FUNCTION register_knowledge_cache_sources() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO knowledge_embedding_cache_sources(project_id, cache_key, document_id)
            SELECT DISTINCT NEW.project_id, NEW.cache_key, k.document_id FROM kb_chunks k
            JOIN kb_documents d ON d.project_id=k.project_id AND d.id=k.document_id
            WHERE k.project_id=NEW.project_id AND k.content_hash=NEW.content_hash
                AND d.deleted_at IS NULL ON CONFLICT DO NOTHING;
            IF NEW.vector IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM knowledge_embedding_cache_sources
                WHERE project_id=NEW.project_id AND cache_key=NEW.cache_key
            ) THEN
                RAISE EXCEPTION 'knowledge_embedding_source_missing' USING ERRCODE='23514';
            END IF;
            RETURN NEW;
        END $$
    """)
    op.execute(
        "CREATE TRIGGER register_knowledge_cache_sources AFTER INSERT ON "
        "knowledge_embedding_cache FOR EACH ROW EXECUTE FUNCTION "
        "register_knowledge_cache_sources()"
    )
    op.execute("""
        CREATE FUNCTION guard_knowledge_cache_result() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.vector IS NOT NULL AND NOT EXISTS (
                SELECT 1 FROM knowledge_embedding_cache_sources s JOIN kb_documents d
                    ON d.project_id=s.project_id AND d.id=s.document_id
                WHERE s.project_id=NEW.project_id AND s.cache_key=NEW.cache_key
                    AND d.deleted_at IS NULL
            ) THEN
                NEW.vector=NULL;
                NEW.status='invalid';
            END IF;
            RETURN NEW;
        END $$
    """)
    op.execute(
        "CREATE TRIGGER guard_knowledge_cache_result BEFORE UPDATE OF vector, status "
        "ON knowledge_embedding_cache FOR EACH ROW EXECUTE FUNCTION "
        "guard_knowledge_cache_result()"
    )


def downgrade():
    for table, name in (
        ("knowledge_embedding_cache", "guard_knowledge_cache_result"),
        ("knowledge_embedding_cache", "register_knowledge_cache_sources"),
        ("kb_chunks", "register_knowledge_chunk_cache_sources"),
        ("kb_chunks", "guard_knowledge_chunk_source"),
        ("kb_documents", "guard_closed_knowledge_document"),
    ):
        op.execute(f'DROP TRIGGER "{name}" ON "{table}"')
        op.execute(f'DROP FUNCTION "{name}"()')
    op.drop_table("knowledge_embedding_cache_sources")
    op.drop_table("knowledge_document_deletions")
    op.drop_column("kb_documents", "deleted_at")
