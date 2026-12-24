"""Persist the LLM cursor with each test-chat assistant turn."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "20270114_test_chat_cursor"
down_revision = "20270113_knowledge_deletion"
branch_labels = None
depends_on = None

_CHECK = (
    "llm_cursor IS NULL OR (role = 'assistant' AND "
    "jsonb_typeof(llm_cursor) = 'object' AND "
    "llm_cursor ?& ARRAY['scenario_id', 'node_id'] AND "
    "llm_cursor - ARRAY['scenario_id', 'node_id'] = '{}'::jsonb AND "
    "jsonb_typeof(llm_cursor->'scenario_id') = 'string' AND "
    "jsonb_typeof(llm_cursor->'node_id') = 'string' AND "
    "length(llm_cursor->>'scenario_id') > 0 AND length(llm_cursor->>'node_id') > 0)"
)


def upgrade():
    op.add_column(
        "agent_test_messages",
        sa.Column(
            "llm_cursor",
            postgresql.JSONB(none_as_null=True),
            nullable=True,
        ),
    )
    op.create_check_constraint("ck_agent_test_messages_llm_cursor", "agent_test_messages", _CHECK)


def downgrade():
    op.drop_constraint("ck_agent_test_messages_llm_cursor", "agent_test_messages", type_="check")
    op.drop_column("agent_test_messages", "llm_cursor")
