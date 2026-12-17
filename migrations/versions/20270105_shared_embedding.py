"""Require a complete shared embedding model identity."""

from alembic import op

revision = "20270105_shared_embedding"
down_revision = "20270104_catalog_validation"
branch_labels = None
depends_on = None


def upgrade():
    op.execute("""ALTER TABLE project_knowledge_settings ADD CONSTRAINT
        ck_project_embedding_model_pair CHECK
        ((embedding_model_id IS NULL) = (embedding_model_version IS NULL))""")
    op.execute("""ALTER TABLE project_knowledge_settings ADD CONSTRAINT
        ck_project_embedding_model_version CHECK
        (embedding_model_version IS NULL OR embedding_model_version > 0)""")


def downgrade():
    op.execute(
        "ALTER TABLE project_knowledge_settings DROP CONSTRAINT ck_project_embedding_model_version"
    )
    op.execute(
        "ALTER TABLE project_knowledge_settings DROP CONSTRAINT ck_project_embedding_model_pair"
    )
