"""Add timed operator offers and escalation pause state."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "20261217_escalation_offers"
down_revision = "20261216_scenario_templates"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.add_column(
        "escalations",
        sa.Column("offer_count", sa.Integer(), server_default="0", nullable=False),
    )
    op.add_column(
        "escalations",
        sa.Column("offer_generation", sa.Integer(), server_default="0", nullable=False),
    )
    op.add_column(
        "escalations",
        sa.Column(
            "offered_membership_ids",
            postgresql.JSONB(astext_type=sa.Text()),
            server_default=sa.text("'[]'::jsonb"),
            nullable=False,
        ),
    )
    op.add_column(
        "escalations",
        sa.Column("offer_timeout_seconds", sa.Integer(), server_default="30", nullable=False),
    )
    op.add_column(
        "escalations",
        sa.Column("offer_expires_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "escalations",
        sa.Column("offer_accepted_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "escalations",
        sa.Column("search_notice_sent_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "escalations",
        sa.Column("missed_at", sa.DateTime(timezone=True), nullable=True),
    )
    op.add_column(
        "escalations",
        sa.Column(
            "after_missed_action",
            sa.String(length=32),
            server_default="pause",
            nullable=False,
        ),
    )
    op.add_column(
        "dialog_sessions",
        sa.Column("automation_paused", sa.Boolean(), server_default=sa.false(), nullable=False),
    )
    op.create_check_constraint(
        "ck_escalations_status",
        "escalations",
        "status IN ('open', 'searching', 'missed', 'resolved')",
    )
    op.create_check_constraint(
        "ck_escalations_offer_count", "escalations", "offer_count >= 0"
    )
    op.create_check_constraint(
        "ck_escalations_offer_generation", "escalations", "offer_generation >= 0"
    )
    op.create_check_constraint(
        "ck_escalations_offer_timeout", "escalations", "offer_timeout_seconds > 0"
    )
    op.create_check_constraint(
        "ck_escalations_after_missed_action",
        "escalations",
        "after_missed_action IN ('pause', 'resume_on_unmatched')",
    )
    op.execute(
        """
        UPDATE escalations
        SET sla_deadline = now() + interval '5 minutes',
            offer_count = CASE WHEN assignee_membership_id IS NULL THEN 0 ELSE 1 END,
            offer_generation = CASE WHEN assignee_membership_id IS NULL THEN 1 ELSE 0 END,
            offered_membership_ids = CASE
                WHEN assignee_membership_id IS NULL THEN '[]'::jsonb
                ELSE jsonb_build_array(assignee_membership_id)
            END,
            offer_accepted_at = CASE
                WHEN assignee_membership_id IS NULL THEN NULL
                ELSE now()
            END
        WHERE status = 'open'
        """
    )
    op.execute(
        """
        INSERT INTO background_jobs (
            id,
            project_id,
            queue,
            kind,
            status,
            payload,
            idempotency_key,
            correlation_id,
            attempts,
            max_attempts,
            priority,
            available_at
        )
        SELECT
            md5('escalation-offer-backfill:' || escalation.id),
            escalation.project_id,
            'inbound_dialog',
            'process_escalation_offer',
            'pending',
            jsonb_build_object(
                'project_id', escalation.project_id,
                'escalation_id', escalation.id,
                'generation', 1,
                'correlation_id', escalation.id
            ),
            'escalation-offer:' || escalation.id || ':' || '1',
            escalation.id,
            0,
            8,
            0,
            now()
        FROM escalations AS escalation
        WHERE escalation.status = 'open'
          AND escalation.assignee_membership_id IS NULL
        ON CONFLICT DO NOTHING
        """
    )
    op.drop_index("uq_escalations_open_project_session", table_name="escalations")
    op.create_index(
        "uq_escalations_open_project_session",
        "escalations",
        ["project_id", "session_id"],
        unique=True,
        postgresql_where=sa.text("status IN ('open', 'searching')"),
    )


def downgrade() -> None:
    op.drop_index("uq_escalations_open_project_session", table_name="escalations")
    op.execute("UPDATE escalations SET status = 'open' WHERE status = 'searching'")
    op.execute("UPDATE escalations SET status = 'resolved' WHERE status = 'missed'")
    op.create_index(
        "uq_escalations_open_project_session",
        "escalations",
        ["project_id", "session_id"],
        unique=True,
        postgresql_where=sa.text("status = 'open'"),
    )
    op.drop_constraint("ck_escalations_after_missed_action", "escalations", type_="check")
    op.drop_constraint("ck_escalations_offer_timeout", "escalations", type_="check")
    op.drop_constraint("ck_escalations_offer_generation", "escalations", type_="check")
    op.drop_constraint("ck_escalations_offer_count", "escalations", type_="check")
    op.drop_constraint("ck_escalations_status", "escalations", type_="check")
    op.drop_column("dialog_sessions", "automation_paused")
    op.drop_column("escalations", "after_missed_action")
    op.drop_column("escalations", "missed_at")
    op.drop_column("escalations", "search_notice_sent_at")
    op.drop_column("escalations", "offer_accepted_at")
    op.drop_column("escalations", "offer_expires_at")
    op.drop_column("escalations", "offer_timeout_seconds")
    op.drop_column("escalations", "offered_membership_ids")
    op.drop_column("escalations", "offer_generation")
    op.drop_column("escalations", "offer_count")
