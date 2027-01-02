"""Durable confirmation context and immutable buyer evidence."""

import sqlalchemy as sa
from alembic import op

revision = "20270121_lead_confirmation"
down_revision = "20270120_lead_preparation"
branch_labels = None
depends_on = None


def upgrade():
    op.add_column("lead_proposals", sa.Column("question_presented_at", sa.DateTime(timezone=True)))
    op.add_column("lead_proposals", sa.Column("question_suspended_at", sa.DateTime(timezone=True)))
    op.add_column("lead_proposals", sa.Column("presentation_transport", sa.String(32)))
    op.create_index(
        "ix_lead_proposals_action", "lead_proposals", ["project_id", "action_token_hash"]
    )
    # Step 8 had no trusted consumer or presentation receipt. Never activate its
    # historical buttons merely because the new consumer was deployed.
    op.execute(
        "UPDATE lead_proposals SET question_suspended_at = clock_timestamp() "
        "WHERE status = 'pending'"
    )
    op.execute("""
        CREATE FUNCTION protect_buyer_lead_snapshot() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF OLD.proposal_id IS NOT NULL AND
                ROW(NEW.project_id, NEW.customer_id, NEW.session_id, NEW.proposal_id,
                    NEW.idempotency_key, NEW.customer_confirmed, NEW.consent_given,
                    NEW.request_data, NEW.created_at)
                IS DISTINCT FROM
                ROW(OLD.project_id, OLD.customer_id, OLD.session_id, OLD.proposal_id,
                    OLD.idempotency_key, OLD.customer_confirmed, OLD.consent_given,
                    OLD.request_data, OLD.created_at)
            THEN RAISE EXCEPTION 'buyer confirmation snapshot is immutable'; END IF;
            RETURN NEW;
        END $$
    """)
    op.execute("""
        CREATE TRIGGER protect_buyer_lead_snapshot BEFORE UPDATE ON leads
        FOR EACH ROW EXECUTE FUNCTION protect_buyer_lead_snapshot()
    """)
    op.execute("""
        CREATE FUNCTION protect_confirmed_lead_proposal() RETURNS trigger LANGUAGE plpgsql AS $$
        BEGIN
            IF OLD.status = 'confirmed' AND
                (to_jsonb(NEW) - 'updated_at' - 'question_suspended_at') IS DISTINCT FROM
                (to_jsonb(OLD) - 'updated_at' - 'question_suspended_at')
            THEN RAISE EXCEPTION 'confirmed proposal is immutable'; END IF;
            RETURN NEW;
        END $$
    """)
    op.execute("""
        CREATE TRIGGER protect_confirmed_lead_proposal BEFORE UPDATE ON lead_proposals
        FOR EACH ROW EXECUTE FUNCTION protect_confirmed_lead_proposal()
    """)


def downgrade():
    op.execute("""DO $$ BEGIN
        IF EXISTS (SELECT 1 FROM leads WHERE proposal_id IS NOT NULL)
           OR EXISTS (SELECT 1 FROM lead_proposals WHERE status = 'confirmed')
        THEN RAISE EXCEPTION 'cannot discard buyer confirmation evidence'; END IF;
    END $$""")
    op.execute("DROP TRIGGER protect_confirmed_lead_proposal ON lead_proposals")
    op.execute("DROP FUNCTION protect_confirmed_lead_proposal()")
    op.execute("DROP TRIGGER protect_buyer_lead_snapshot ON leads")
    op.execute("DROP FUNCTION protect_buyer_lead_snapshot()")
    op.drop_index("ix_lead_proposals_action", table_name="lead_proposals")
    op.drop_column("lead_proposals", "presentation_transport")
    op.drop_column("lead_proposals", "question_suspended_at")
    op.drop_column("lead_proposals", "question_presented_at")
