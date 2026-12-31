"""Durable customer needs and server-owned pending lead previews."""

import sqlalchemy as sa
from alembic import op

revision = "20270120_lead_preparation"
down_revision = "20270119_customer_capacity"
branch_labels = None
depends_on = None


def upgrade():
    op.execute(
        sa.text("""
CREATE TABLE customer_needs (
        id VARCHAR(36) NOT NULL,
        project_id VARCHAR(100) NOT NULL,
        customer_id VARCHAR(36) NOT NULL,
        session_id VARCHAR(100) NOT NULL,
        dialog_generation INTEGER NOT NULL,
        status VARCHAR(16) NOT NULL,
        revision INTEGER NOT NULL,
        description VARCHAR(4000) NOT NULL,
        parameters JSONB NOT NULL,
        facts JSONB NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        PRIMARY KEY (id),
        CONSTRAINT uq_customer_needs_project_id UNIQUE (project_id, id),
        CONSTRAINT fk_customer_needs_customer FOREIGN KEY(project_id, customer_id)
REFERENCES customers (project_id, id) ON DELETE CASCADE,
        CONSTRAINT fk_customer_needs_session FOREIGN KEY(project_id, session_id)
REFERENCES dialog_sessions (project_id, id) ON DELETE RESTRICT,
        CONSTRAINT ck_customer_needs_revision CHECK (revision >= 1 AND dialog_generation
>= 0),
        CONSTRAINT ck_customer_needs_status CHECK (status IN ('active', 'resolved',
'closed'))
)
""")
    )
    op.execute(
        sa.text("""
CREATE INDEX ix_customer_needs_customer ON customer_needs (project_id, customer_id,
created_at, id)
""")
    )
    op.execute(
        sa.text("""
CREATE UNIQUE INDEX uq_customer_needs_active_context ON customer_needs (project_id,
session_id, dialog_generation) WHERE status = 'active'
""")
    )
    op.execute(
        sa.text("""
CREATE TABLE lead_proposals (
        id VARCHAR(36) NOT NULL,
        project_id VARCHAR(100) NOT NULL,
        customer_id VARCHAR(36) NOT NULL,
        session_id VARCHAR(100) NOT NULL,
        channel_id VARCHAR(100) NOT NULL,
        identity_id VARCHAR(36) NOT NULL,
        collection_id VARCHAR(36) NOT NULL,
        need_id VARCHAR(36) NOT NULL,
        dialog_generation INTEGER NOT NULL,
        revision INTEGER NOT NULL,
        status VARCHAR(16) NOT NULL,
        need VARCHAR(4000) NOT NULL,
        items JSONB NOT NULL,
        parameters JSONB NOT NULL,
        content_hash VARCHAR(64) NOT NULL,
        contact_revision INTEGER NOT NULL,
        private_buyer_snapshot JSONB NOT NULL,
        action_token_hash VARCHAR(64) NOT NULL,
        action_token_encrypted TEXT NOT NULL,
        source_inbox_id VARCHAR(36) NOT NULL,
        source_scenario_id VARCHAR(100) NOT NULL,
        source_node_id VARCHAR(100) NOT NULL,
        presentation_message_id VARCHAR(36),
        accepted_action_source VARCHAR(32),
        accepted_action_id VARCHAR(200),
        confirmed_at TIMESTAMP WITH TIME ZONE,
        expires_at TIMESTAMP WITH TIME ZONE NOT NULL,
        created_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        updated_at TIMESTAMP WITH TIME ZONE DEFAULT now() NOT NULL,
        PRIMARY KEY (id),
        CONSTRAINT uq_lead_proposals_project_id UNIQUE (project_id, id),
        CONSTRAINT fk_lead_proposals_presentation FOREIGN KEY(project_id, session_id,
presentation_message_id) REFERENCES chat_messages (project_id, session_id, id) ON DELETE
RESTRICT,
        CONSTRAINT fk_lead_proposals_customer FOREIGN KEY(project_id, customer_id)
REFERENCES customers (project_id, id) ON DELETE CASCADE,
        CONSTRAINT fk_lead_proposals_session_channel FOREIGN KEY(project_id, session_id,
channel_id) REFERENCES dialog_sessions (project_id, id, channel_id) ON DELETE RESTRICT,
        CONSTRAINT fk_lead_proposals_identity FOREIGN KEY(project_id, identity_id,
customer_id) REFERENCES customer_identities (project_id, id, customer_id) ON DELETE
RESTRICT,
        CONSTRAINT fk_lead_proposals_need FOREIGN KEY(project_id, need_id) REFERENCES
customer_needs (project_id, id) ON DELETE RESTRICT,
        CONSTRAINT fk_lead_proposals_collection FOREIGN KEY(project_id, collection_id,
customer_id) REFERENCES customer_contact_collections (project_id, id, customer_id) ON
DELETE RESTRICT,
        CONSTRAINT ck_lead_proposals_revision CHECK (revision >= 1 AND dialog_generation
>= 0 AND contact_revision >= 1),
        CONSTRAINT ck_lead_proposals_status CHECK (status IN ('pending', 'confirmed',
'cancelled', 'expired'))
)
""")
    )
    op.execute(
        sa.text("""
CREATE INDEX ix_lead_proposals_customer ON lead_proposals (project_id, customer_id,
created_at, id)
""")
    )
    op.execute(
        sa.text("""
CREATE UNIQUE INDEX uq_lead_proposals_pending_context ON lead_proposals (project_id,
session_id, dialog_generation) WHERE status = 'pending'
""")
    )
    op.add_column("lead_proposals", sa.Column("presentation_text", sa.Text(), nullable=False))
    op.add_column("leads", sa.Column("proposal_id", sa.String(36), nullable=True))
    op.create_foreign_key(
        "fk_leads_proposal",
        "leads",
        "lead_proposals",
        ["project_id", "proposal_id"],
        ["project_id", "id"],
        ondelete="RESTRICT",
    )
    op.create_unique_constraint("uq_leads_project_proposal", "leads", ["project_id", "proposal_id"])


def downgrade():
    op.execute(
        sa.text("""DO $$ BEGIN
        IF EXISTS (SELECT 1 FROM lead_proposals) OR EXISTS (SELECT 1 FROM customer_needs)
        THEN RAISE EXCEPTION 'cannot discard customer inquiry history'; END IF;
    END $$""")
    )
    op.drop_constraint("uq_leads_project_proposal", "leads", type_="unique")
    op.drop_constraint("fk_leads_proposal", "leads", type_="foreignkey")
    op.drop_column("leads", "proposal_id")
    op.drop_table("lead_proposals")
    op.drop_table("customer_needs")
