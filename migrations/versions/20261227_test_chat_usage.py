"""Store billed LLM usage on test-chat assistant messages."""

import sqlalchemy as sa
from alembic import op

revision = "20261227_test_chat_usage"
down_revision = "20261226_typed_templates"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "agent_test_messages",
        sa.Column("input_tokens", sa.BigInteger(), nullable=True),
    )
    op.add_column(
        "agent_test_messages",
        sa.Column("output_tokens", sa.BigInteger(), nullable=True),
    )
    op.add_column(
        "agent_test_messages",
        sa.Column("dancoin_cost", sa.Numeric(12, 2), nullable=True),
    )
    op.create_check_constraint(
        "ck_agent_test_messages_usage_nonnegative",
        "agent_test_messages",
        "(input_tokens IS NULL OR input_tokens >= 0) AND "
        "(output_tokens IS NULL OR output_tokens >= 0) AND "
        "(dancoin_cost IS NULL OR dancoin_cost >= 0)",
    )
    op.create_check_constraint(
        "ck_agent_test_messages_usage_assistant_only",
        "agent_test_messages",
        "role = 'assistant' OR "
        "(input_tokens IS NULL AND output_tokens IS NULL AND dancoin_cost IS NULL)",
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_agent_test_messages_usage_assistant_only",
        "agent_test_messages",
        type_="check",
    )
    op.drop_constraint(
        "ck_agent_test_messages_usage_nonnegative",
        "agent_test_messages",
        type_="check",
    )
    op.drop_column("agent_test_messages", "dancoin_cost")
    op.drop_column("agent_test_messages", "output_tokens")
    op.drop_column("agent_test_messages", "input_tokens")
