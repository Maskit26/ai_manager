from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import uuid4

from sqlalchemy import (
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    event,
    func,
    inspect,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from ai_seller_core.persistence.base import Base
from ai_seller_core.persistence.safe_json import PrivacyRedactedJSONB, RedactedJSONB

_AUDIT_DIFF_FIELDS_BY_ACTION = {
    "tool.runtime.executed": {"tool_name", "status", "error_code"},
    "account.provisioned": {"owner_user_id"},
    "membership.added": {"user_id", "role"},
    "membership.role_changed": {"user_id", "from_role", "to_role"},
    "membership.removed": {"user_id", "role"},
    "membership.status_changed": {
        "user_id",
        "role",
        "from_status",
        "to_status",
    },
    "project_operator.assigned": {"project_id", "user_id"},
    "project_operator.status_changed": {
        "project_id",
        "user_id",
        "from_status",
        "to_status",
    },
    "dialog_operator.assigned": {"user_id"},
    "dialog_operator.released": {"user_id"},
    "escalation.claimed": {"user_id"},
    "escalation.auto_assigned": {"user_id"},
    "escalation.resolved": {"user_id", "status"},
    "escalation.offer_made": {"user_id"},
    "escalation.offer_expired": {"user_id"},
    "escalation.searching": {"status"},
    "escalation.missed": {"status"},
    "project.deletion_requested": {"from_status", "to_status"},
    "project.created": {"to_status"},
    "project.updated": {"changed_fields"},
    "project.dialog_settings.updated": {"revision"},
    "project.customer_collection_settings.updated": {"revision"},
    "customer.collection.completed": {"collection_id", "revision", "source"},
    "customer.collection.skipped": {"collection_id", "revision", "source"},
    "customer.capacity.purchased": {"purchase_id", "slots", "charged_dancoin", "capacity_revision"},
    "project.knowledge_settings.updated": {"revision"},
    "knowledge.document.deletion_requested": {"operation_id", "versions"},
    "project.restored": {"from_status", "to_status"},
    "billing.subscription_change_scheduled": {
        "from_tariff_plan_id",
        "to_tariff_plan_id",
        "billing_period",
        "effective_at",
    },
    "billing.refund_requested": {"payment_id"},
    "retention.expired": set(),
    "retention.retained": set(),
}


def _new_id() -> str:
    return str(uuid4())


class ToolExecution(Base):
    __tablename__ = "tool_executions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["project_id", "session_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id"],
            name="fk_tool_executions_project_session",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "session_id", "message_id"],
            ["chat_messages.project_id", "chat_messages.session_id", "chat_messages.id"],
            name="fk_tool_executions_project_session_message",
            ondelete="RESTRICT",
        ),
        Index(
            "ix_tool_executions_project_session_message",
            "project_id",
            "session_id",
            "message_id",
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    session_id: Mapped[str] = mapped_column(String(100), nullable=False)
    message_id: Mapped[str | None] = mapped_column(String(36))
    tool_name: Mapped[str] = mapped_column(String(128), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    arguments: Mapped[dict[str, Any]] = mapped_column(RedactedJSONB(), nullable=False, default=dict)
    result: Mapped[dict[str, Any] | None] = mapped_column(RedactedJSONB())
    error_code: Mapped[str | None] = mapped_column(String(100))
    started_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Lead(Base):
    __tablename__ = "leads"
    __table_args__ = (
        UniqueConstraint("project_id", "id", name="uq_leads_project_id"),
        UniqueConstraint("project_id", "idempotency_key", name="uq_leads_project_idempotency"),
        ForeignKeyConstraint(
            ["project_id", "session_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id"],
            name="fk_leads_project_session",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "customer_id"],
            ["customers.project_id", "customers.id"],
            name="fk_leads_project_customer",
            ondelete="RESTRICT",
        ),
        Index("ix_leads_project_status_created", "project_id", "status", "created_at"),
        CheckConstraint("revision >= 1", name="ck_leads_revision"),
        Index("ix_leads_project_customer_created", "project_id", "customer_id", "created_at", "id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    session_id: Mapped[str] = mapped_column(String(100), nullable=False)
    customer_id: Mapped[str] = mapped_column(String(36), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(200), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1")
    customer_confirmed: Mapped[bool] = mapped_column(nullable=False, default=False)
    consent_given: Mapped[bool] = mapped_column(nullable=False, default=False)
    request_data: Mapped[dict[str, Any]] = mapped_column(
        RedactedJSONB(), nullable=False, default=dict
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class LeadItem(Base):
    __tablename__ = "lead_items"
    __table_args__ = (
        ForeignKeyConstraint(
            ["project_id", "lead_id"],
            ["leads.project_id", "leads.id"],
            name="fk_lead_items_project_lead",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["project_id", "product_id"],
            ["products.project_id", "products.id"],
            name="fk_lead_items_project_product",
            ondelete="RESTRICT",
        ),
        Index("ix_lead_items_project_lead", "project_id", "lead_id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    lead_id: Mapped[str] = mapped_column(String(36), nullable=False)
    product_id: Mapped[str | None] = mapped_column(String(36))
    quantity: Mapped[float] = mapped_column(Numeric(12, 3), nullable=False)
    product_snapshot: Mapped[dict[str, Any]] = mapped_column(RedactedJSONB(), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class Escalation(Base):
    __tablename__ = "escalations"
    __table_args__ = (
        ForeignKeyConstraint(
            ["project_id", "account_id"],
            ["projects.id", "projects.account_id"],
            name="fk_escalations_project_account",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "session_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id"],
            name="fk_escalations_project_session",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["assignee_membership_id", "account_id"],
            ["account_memberships.id", "account_memberships.account_id"],
            name="fk_escalations_assignee_membership_account",
            ondelete="RESTRICT",
        ),
        Index("ix_escalations_project_status", "project_id", "status"),
        Index("ix_escalations_project_sla", "project_id", "sla_deadline"),
        Index(
            "uq_escalations_open_project_session",
            "project_id",
            "session_id",
            unique=True,
            postgresql_where=text("status IN ('open', 'searching')"),
        ),
        CheckConstraint(
            "status IN ('open', 'searching', 'missed', 'resolved')",
            name="ck_escalations_status",
        ),
        CheckConstraint("offer_count >= 0", name="ck_escalations_offer_count"),
        CheckConstraint("offer_generation >= 0", name="ck_escalations_offer_generation"),
        CheckConstraint("offer_timeout_seconds > 0", name="ck_escalations_offer_timeout"),
        CheckConstraint(
            "after_missed_action IN ('pause', 'resume_on_unmatched')",
            name="ck_escalations_after_missed_action",
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    account_id: Mapped[str] = mapped_column(String(36), nullable=False)
    session_id: Mapped[str] = mapped_column(String(100), nullable=False)
    reason: Mapped[str] = mapped_column(String(200), nullable=False)
    summary: Mapped[str] = mapped_column(Text, nullable=False)
    assignee_membership_id: Mapped[str | None] = mapped_column(String(36))
    sla_deadline: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    offer_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    offer_generation: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    offered_membership_ids: Mapped[list[str]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    offer_timeout_seconds: Mapped[int] = mapped_column(
        Integer, nullable=False, default=30, server_default="30"
    )
    offer_expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    offer_accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    search_notice_sent_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    missed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    after_missed_action: Mapped[str] = mapped_column(
        String(32), nullable=False, default="pause", server_default="pause"
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class AuditLog(Base):
    __tablename__ = "audit_log"
    __table_args__ = (
        ForeignKeyConstraint(
            ["project_id", "account_id"],
            ["projects.id", "projects.account_id"],
            name="fk_audit_log_project_account",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "actor_id IS NULL OR system_actor IS NULL",
            name="ck_audit_log_actor_source_exclusive",
        ),
        Index("ix_audit_log_project_time_type", "project_id", "created_at", "action"),
        Index("ix_audit_log_account_time_type", "account_id", "created_at", "action"),
        Index("ix_audit_log_created_at", "created_at"),
        Index("ix_audit_log_actor_id", "actor_id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    account_id: Mapped[str] = mapped_column(
        String(100), ForeignKey("accounts.id", ondelete="RESTRICT"), nullable=False
    )
    project_id: Mapped[str | None] = mapped_column(String(100))
    actor_id: Mapped[str | None] = mapped_column(
        Text,
        ForeignKey("users.id", name="fk_audit_log_actor_id_users", ondelete="RESTRICT"),
    )
    system_actor: Mapped[str | None] = mapped_column(String(100))
    action: Mapped[str] = mapped_column(String(100), nullable=False)
    entity_type: Mapped[str] = mapped_column(String(100), nullable=False)
    entity_id: Mapped[str] = mapped_column(String(100), nullable=False)
    diff: Mapped[dict[str, Any]] = mapped_column(
        PrivacyRedactedJSONB(), nullable=False, default=dict
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


def validate_audit_diff(action: str, diff: object) -> dict[str, str]:
    allowed_fields = _AUDIT_DIFF_FIELDS_BY_ACTION.get(action)
    if allowed_fields is None:
        raise ValueError(f"Audit action is not allowlisted: {action}")
    if not isinstance(diff, dict):
        raise TypeError("Audit diff must be a mapping")
    if any(not isinstance(key, str) for key in diff):
        raise TypeError("Audit diff keys must be strings")

    unexpected_fields = set(diff) - allowed_fields
    if unexpected_fields:
        raise ValueError(
            f"Audit diff contains fields that are not allowlisted for {action}: "
            f"{', '.join(sorted(unexpected_fields))}"
        )
    if any(not isinstance(value, str) for value in diff.values()):
        raise TypeError("Audit diff values must be strings")
    return dict(diff)


@event.listens_for(AuditLog, "before_insert")
@event.listens_for(AuditLog, "before_update")
def _validate_audit_log_diff(_mapper: Any, _connection: Any, target: AuditLog) -> None:
    if target.diff is None and not inspect(target).attrs.diff.history.has_changes():
        target.diff = {}
    target.diff = validate_audit_diff(target.action, target.diff)


class ProjectDeletionRequest(Base):
    __tablename__ = "project_deletion_requests"
    __table_args__ = (
        CheckConstraint(
            "status IN ('pending', 'completed', 'cancelled')",
            name="ck_project_deletion_requests_status",
        ),
        Index(
            "ix_project_deletion_requests_status_requested",
            "status",
            "requested_at",
        ),
    )

    project_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    previous_status: Mapped[str] = mapped_column(String(32), nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    requested_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class LlmCall(Base):
    __tablename__ = "llm_calls"
    __table_args__ = (
        ForeignKeyConstraint(
            ["project_id", "account_id"],
            ["projects.id", "projects.account_id"],
            name="fk_llm_calls_project_account",
            ondelete="RESTRICT",
        ),
        Index("ix_llm_calls_account_time", "account_id", "created_at"),
        Index("ix_llm_calls_project_time", "project_id", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    account_id: Mapped[str] = mapped_column(String(100), nullable=False)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    provider: Mapped[str] = mapped_column(String(100), nullable=False)
    model: Mapped[str] = mapped_column(String(100), nullable=False)
    purpose: Mapped[str] = mapped_column(String(100), nullable=False)
    input_tokens: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    output_tokens: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    latency_ms: Mapped[int | None] = mapped_column(Integer)
    error_code: Mapped[str | None] = mapped_column(String(100))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class UsageCounter(Base):
    __tablename__ = "usage_counters"
    __table_args__ = (
        UniqueConstraint(
            "project_id",
            "period_start",
            "metric",
            name="uq_usage_counters_project_period_metric",
        ),
        ForeignKeyConstraint(
            ["project_id", "account_id"],
            ["projects.id", "projects.account_id"],
            name="fk_usage_counters_project_account",
            ondelete="RESTRICT",
        ),
        Index("ix_usage_counters_account_time", "account_id", "period_start"),
        Index("ix_usage_counters_project_time", "project_id", "period_start"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    account_id: Mapped[str] = mapped_column(String(100), nullable=False)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    period_start: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    metric: Mapped[str] = mapped_column(String(100), nullable=False)
    value: Mapped[Decimal] = mapped_column(Numeric(20, 6), nullable=False, default=Decimal("0"))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
