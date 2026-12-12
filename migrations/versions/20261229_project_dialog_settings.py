"""Add revisioned project dialog settings."""

import sqlalchemy as sa
from alembic import op
from sqlalchemy.dialects import postgresql

revision = "20261229_dialog_settings"
down_revision = "20261228_llm_model_meta"
branch_labels = None
depends_on = None


_LEGACY_SETTINGS = """{
  "schema_version": 1,
  "history": {"max_messages": 20, "max_tokens": null, "max_age_seconds": null},
  "operator": {
    "pause_on_operator_message": true,
    "ignore_first_operator_message": false,
    "auto_resume_after_seconds": null,
    "exclude_phrases": [],
    "stop_phrases": [],
    "resume_phrases": [],
    "handoff": {
      "accept_timeout_seconds": 30,
      "search_window_minutes": 5,
      "after_missed_action": "pause"
    }
  },
  "inbound_buffer": {"enabled": false, "quiet_period_seconds": 10},
  "outbound_splitting": {
    "enabled": false,
    "split_mode": "single_newline",
    "sentences_per_message": 3,
    "custom_separator": null,
    "delay_mode": "none",
    "fixed_delay_seconds": 0,
    "random_delay_min_seconds": 1,
    "random_delay_max_seconds": 5,
    "seconds_per_100_characters": 1,
    "max_delay_seconds": 0,
    "interrupt_on_customer_message": true
  },
  "schedule": {"enabled": false, "timezone": null, "days_of_week": [], "work_intervals": []},
  "media": {
    "audio": {
      "mode": "ignore",
      "transcription_model_id": null,
      "transcribe_operator_audio": false,
      "fallback_text": null
    },
    "voice_reply": {"enabled": false, "voice_id": null},
    "image": {"mode": "ignore", "fallback_text": null},
    "video": {"mode": "ignore", "fallback_text": null},
    "files": {"pdf_processing": false, "unsupported_action": "ignore", "fallback_text": null}
  }
}"""


def upgrade() -> None:
    op.create_table(
        "project_dialog_settings",
        sa.Column("project_id", sa.String(length=36), nullable=False),
        sa.Column("revision", sa.Integer(), nullable=False),
        sa.Column(
            "settings",
            postgresql.JSONB(astext_type=sa.Text()),
            nullable=False,
        ),
        sa.Column(
            "created_at",
            sa.DateTime(timezone=True),
            server_default=sa.func.now(),
            nullable=False,
        ),
        sa.Column("created_by", sa.String(length=36), nullable=True),
        sa.CheckConstraint("revision >= 1", name="ck_project_dialog_settings_revision_positive"),
        sa.CheckConstraint(
            "jsonb_typeof(settings) = 'object'",
            name="ck_project_dialog_settings_object",
        ),
        sa.ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_project_dialog_settings_project",
            ondelete="CASCADE",
        ),
        sa.PrimaryKeyConstraint("project_id", "revision", name="pk_project_dialog_settings"),
    )
    op.execute(
        """
            INSERT INTO project_dialog_settings
                (project_id, revision, settings, created_at, created_by)
            SELECT
                p.id,
                1,
                jsonb_set(
                    jsonb_set(
                        jsonb_set(
                            CAST('__LEGACY_SETTINGS__' AS jsonb),
                            '{operator,handoff,accept_timeout_seconds}',
                            COALESCE(
                                ar.snapshot #> ARRAY[
                                    'response_settings',
                                    'operator_accept_timeout_seconds'
                                ],
                                '30'::jsonb
                            ),
                            true
                        ),
                        '{operator,handoff,search_window_minutes}',
                        COALESCE(
                            ar.snapshot #> '{response_settings,operator_search_window_minutes}',
                            '5'::jsonb
                        ),
                        true
                    ),
                    '{operator,handoff,after_missed_action}',
                    COALESCE(
                        ar.snapshot #> '{response_settings,after_missed_action}',
                        '"pause"'::jsonb
                    ),
                    true
                ),
                now(),
                NULL
            FROM projects AS p
            LEFT JOIN agents AS a ON a.project_id = p.id
            LEFT JOIN agent_releases AS ar
                ON ar.project_id = p.id
                AND ar.agent_id = a.id
                AND ar.id = a.active_release_id
            """.replace("__LEGACY_SETTINGS__", _LEGACY_SETTINGS)
    )


    op.add_column(
        "dialog_sessions",
        sa.Column("automation_resume_at", sa.DateTime(timezone=True), nullable=True),
    )


def downgrade() -> None:
    op.drop_column("dialog_sessions", "automation_resume_at")
    op.drop_table("project_dialog_settings")
