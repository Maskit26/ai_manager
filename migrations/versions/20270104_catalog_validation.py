"""Catalog staging validation state and parent graph lookup."""

from alembic import op

revision = "20270104_catalog_validation"
down_revision = "20270103_catalog_step1"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("ALTER TABLE catalog_imports DROP CONSTRAINT ck_catalog_imports_status")
    op.execute("""ALTER TABLE catalog_imports ADD CONSTRAINT ck_catalog_imports_status CHECK
        (status IN ('draft','uploading','ready','pending','processing','completed',
        'completed_with_errors','failed','cancel_requested','cancelled','validated'))""")
    op.execute("ALTER TABLE catalog_import_staging DROP CONSTRAINT ck_catalog_staging_status")
    op.execute("""ALTER TABLE catalog_import_staging ADD CONSTRAINT ck_catalog_staging_status
        CHECK (status IN ('pending','valid','rejected','duplicate'))""")
    op.execute("""CREATE INDEX ix_catalog_staging_parent ON catalog_import_staging
        (project_id, import_id, (normalized ->> 'parent_external_id'))""")


def downgrade():
    op.execute("""DO $$ BEGIN
        IF EXISTS (SELECT 1 FROM catalog_imports WHERE status='validated')
        OR EXISTS (SELECT 1 FROM catalog_import_staging WHERE status='duplicate') THEN
            RAISE EXCEPTION 'Catalog validation state must be drained before downgrade';
        END IF;
        END $$""")
    op.execute("DROP INDEX ix_catalog_staging_parent")
    op.execute("ALTER TABLE catalog_import_staging DROP CONSTRAINT ck_catalog_staging_status")
    op.execute("""ALTER TABLE catalog_import_staging ADD CONSTRAINT ck_catalog_staging_status
        CHECK (status IN ('pending','valid','rejected'))""")
    op.execute("ALTER TABLE catalog_imports DROP CONSTRAINT ck_catalog_imports_status")
    op.execute("""ALTER TABLE catalog_imports ADD CONSTRAINT ck_catalog_imports_status CHECK
        (status IN ('draft','uploading','ready','pending','processing','completed',
        'completed_with_errors','failed','cancel_requested','cancelled'))""")
