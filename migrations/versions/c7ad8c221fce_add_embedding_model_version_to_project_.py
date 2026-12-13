"""Add embedding_model_version to project_knowledge_settings

Revision ID: c7ad8c221fce
Revises: 20270101_knowledge_reindex
Create Date: 2026-12-13 18:33:43.763286
"""
import sqlalchemy as sa
from alembic import op

revision = 'c7ad8c221fce'
down_revision = '20270101_knowledge_reindex'
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        'project_knowledge_settings',
        sa.Column('embedding_model_version', sa.Integer(), nullable=True),
    )
    op.create_foreign_key(
        'fk_project_knowledge_settings_embedding_model',
        'project_knowledge_settings',
        'llm_models',
        ['embedding_model_id', 'embedding_model_version'],
        ['model_id', 'version'],
        ondelete='RESTRICT',
    )


def downgrade() -> None:
    op.drop_constraint(
        'fk_project_knowledge_settings_embedding_model',
        'project_knowledge_settings',
        type_='foreignkey',
    )
    op.drop_column('project_knowledge_settings', 'embedding_model_version')
