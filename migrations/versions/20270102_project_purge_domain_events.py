"""Allow explicit project erasure to remove immutable domain events.

Revision ID: 20270102_purge_domain_events
Revises: c7ad8c221fce
Create Date: 2027-01-02
"""

from alembic import op

revision = "20270102_purge_domain_events"
down_revision = "c7ad8c221fce"
branch_labels = None
depends_on = None


def upgrade() -> None:
    op.execute(
        """
        CREATE OR REPLACE FUNCTION prevent_domain_event_mutation() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP = 'DELETE'
               AND (
                   current_setting('app.project_purge_allowed', true) = 'true'
                   OR current_setting('app.activity_retention_allowed', true) = 'true'
               ) THEN
                RETURN OLD;
            END IF;
            IF TG_OP = 'DELETE'
               AND OLD.occurred_at < CURRENT_TIMESTAMP - INTERVAL '30 days' THEN
                RETURN OLD;
            END IF;
            RAISE EXCEPTION 'Domain events are immutable';
        END;
        $$
        """
    )
    op.execute(
        """
        CREATE OR REPLACE FUNCTION prevent_agent_release_mutation() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP = 'DELETE'
               AND current_setting('app.project_purge_allowed', true) = 'true' THEN
                RETURN OLD;
            END IF;
            RAISE EXCEPTION 'Published agent releases are immutable';
        END;
        $$
        """
    )
    op.execute(
        """
        CREATE OR REPLACE FUNCTION prevent_agent_release_runtime_projection_mutation()
        RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP = 'DELETE'
               AND current_setting('app.project_purge_allowed', true) = 'true' THEN
                RETURN OLD;
            END IF;
            IF TG_OP = 'UPDATE'
               AND OLD.status = 'failed'
               AND NEW.status = 'valid' THEN
                RETURN NEW;
            END IF;
            RAISE EXCEPTION 'Agent release runtime projections are immutable';
        END;
        $$
        """
    )


def downgrade() -> None:
    op.execute(
        """
        CREATE OR REPLACE FUNCTION prevent_agent_release_runtime_projection_mutation()
        RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP = 'UPDATE'
               AND OLD.status = 'failed'
               AND NEW.status = 'valid' THEN
                RETURN NEW;
            END IF;
            RAISE EXCEPTION 'Agent release runtime projections are immutable';
        END;
        $$
        """
    )
    op.execute(
        """
        CREATE OR REPLACE FUNCTION prevent_agent_release_mutation() RETURNS trigger
        LANGUAGE plpgsql AS $$ BEGIN
            RAISE EXCEPTION 'Published agent releases are immutable';
        END; $$
        """
    )
    op.execute(
        """
        CREATE OR REPLACE FUNCTION prevent_domain_event_mutation() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP = 'DELETE'
               AND OLD.occurred_at < CURRENT_TIMESTAMP - INTERVAL '30 days' THEN
                RETURN OLD;
            END IF;
            RAISE EXCEPTION 'Domain events are immutable';
        END;
        $$
        """
    )
