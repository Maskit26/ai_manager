"""Store provider model metadata and support the unset-price sentinel."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "20261228_llm_model_meta"
down_revision = "20261227_test_chat_usage"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "llm_models",
        sa.Column(
            "provider_metadata",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'{}'::jsonb"),
            nullable=False,
        ),
    )

    for constraint_name in (
        "ck_llm_models_input_price_nonnegative",
        "ck_llm_models_output_price_nonnegative",
        "ck_llm_models_long_input_price_nonnegative",
        "ck_llm_models_long_output_price_nonnegative",
        "ck_llm_models_active_has_base_prices",
    ):
        op.drop_constraint(constraint_name, "llm_models", type_="check")

    op.execute(
        """
        UPDATE llm_models
        SET is_active = false
        WHERE is_active
          AND long_context_threshold_tokens IS NOT NULL
          AND (
              long_context_input_price_per_1k IS NULL
              OR long_context_input_price_per_1k < 0
              OR long_context_output_price_per_1k IS NULL
              OR long_context_output_price_per_1k < 0
          )
        """
    )

    op.create_check_constraint(
        "ck_llm_models_input_price_valid",
        "llm_models",
        "input_price_per_1k IS NULL OR input_price_per_1k = -1 OR input_price_per_1k >= 0",
    )
    op.create_check_constraint(
        "ck_llm_models_output_price_valid",
        "llm_models",
        "output_price_per_1k IS NULL OR output_price_per_1k = -1 OR output_price_per_1k >= 0",
    )
    op.create_check_constraint(
        "ck_llm_models_long_input_price_valid",
        "llm_models",
        "long_context_input_price_per_1k IS NULL OR long_context_input_price_per_1k = -1 "
        "OR long_context_input_price_per_1k >= 0",
    )
    op.create_check_constraint(
        "ck_llm_models_long_output_price_valid",
        "llm_models",
        "long_context_output_price_per_1k IS NULL OR long_context_output_price_per_1k = -1 "
        "OR long_context_output_price_per_1k >= 0",
    )
    op.create_check_constraint(
        "ck_llm_models_active_has_base_prices",
        "llm_models",
        "NOT is_active OR (input_price_per_1k IS NOT NULL AND input_price_per_1k >= 0 "
        "AND output_price_per_1k IS NOT NULL AND output_price_per_1k >= 0)",
    )
    op.create_check_constraint(
        "ck_llm_models_active_has_long_context_prices",
        "llm_models",
        "NOT is_active OR long_context_threshold_tokens IS NULL OR "
        "(long_context_input_price_per_1k IS NOT NULL "
        "AND long_context_input_price_per_1k >= 0 "
        "AND long_context_output_price_per_1k IS NOT NULL "
        "AND long_context_output_price_per_1k >= 0)",
    )
    op.create_check_constraint(
        "ck_llm_models_active_long_context_prices_nonnegative",
        "llm_models",
        "NOT is_active OR "
        "(long_context_input_price_per_1k IS NULL OR long_context_input_price_per_1k >= 0) "
        "AND (long_context_output_price_per_1k IS NULL OR long_context_output_price_per_1k >= 0)",
    )


def downgrade() -> None:
    op.drop_constraint(
        "ck_llm_models_active_has_long_context_prices",
        "llm_models",
        type_="check",
    )
    op.drop_constraint(
        "ck_llm_models_active_long_context_prices_nonnegative",
        "llm_models",
        type_="check",
    )
    op.drop_constraint(
        "ck_llm_models_active_has_base_prices",
        "llm_models",
        type_="check",
    )
    for constraint_name in (
        "ck_llm_models_input_price_valid",
        "ck_llm_models_output_price_valid",
        "ck_llm_models_long_input_price_valid",
        "ck_llm_models_long_output_price_valid",
    ):
        op.drop_constraint(constraint_name, "llm_models", type_="check")

    op.execute(
        """
        UPDATE llm_models
        SET is_active = false,
            input_price_per_1k = CASE
                WHEN input_price_per_1k < 0 THEN NULL
                ELSE input_price_per_1k
            END,
            output_price_per_1k = CASE
                WHEN output_price_per_1k < 0 THEN NULL
                ELSE output_price_per_1k
            END
        WHERE input_price_per_1k < 0 OR output_price_per_1k < 0
        """
    )
    op.execute(
        """
        UPDATE llm_models
        SET is_active = false,
            long_context_input_price_per_1k = CASE
                WHEN long_context_input_price_per_1k < 0 THEN NULL
                ELSE long_context_input_price_per_1k
            END,
            long_context_output_price_per_1k = CASE
                WHEN long_context_output_price_per_1k < 0 THEN NULL
                ELSE long_context_output_price_per_1k
            END
        WHERE long_context_input_price_per_1k < 0
           OR long_context_output_price_per_1k < 0
        """
    )

    op.create_check_constraint(
        "ck_llm_models_input_price_nonnegative",
        "llm_models",
        "input_price_per_1k IS NULL OR input_price_per_1k >= 0",
    )
    op.create_check_constraint(
        "ck_llm_models_output_price_nonnegative",
        "llm_models",
        "output_price_per_1k IS NULL OR output_price_per_1k >= 0",
    )
    op.create_check_constraint(
        "ck_llm_models_long_input_price_nonnegative",
        "llm_models",
        "long_context_input_price_per_1k IS NULL OR long_context_input_price_per_1k >= 0",
    )
    op.create_check_constraint(
        "ck_llm_models_long_output_price_nonnegative",
        "llm_models",
        "long_context_output_price_per_1k IS NULL OR long_context_output_price_per_1k >= 0",
    )
    op.create_check_constraint(
        "ck_llm_models_active_has_base_prices",
        "llm_models",
        "NOT is_active OR (input_price_per_1k IS NOT NULL AND output_price_per_1k IS NOT NULL)",
    )
    op.drop_column("llm_models", "provider_metadata")
