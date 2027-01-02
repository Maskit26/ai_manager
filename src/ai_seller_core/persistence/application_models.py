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
    "lead.customer_confirmed": {"proposal_id", "revision", "method", "inbox_event_id"},
    "lead.status_changed": {"from_status", "to_status", "revision", "actor_role"},
    "lead.proposal.cancelled": {"proposal_id", "revision", "method", "inbox_event_id"},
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
        UniqueConstraint("project_id", "proposal_id", name="uq_leads_project_proposal"),
        ForeignKeyConstraint(
            ["project_id", "proposal_id"],
            ["lead_proposals.project_id", "lead_proposals.id"],
            name="fk_leads_proposal",
            ondelete="RESTRICT",
        ),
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
    proposal_id: Mapped[str | None] = mapped_column(String(36))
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


class CustomerNeed(Base):
    """Business-only inquiry state, independent of bounded model history."""

    __tablename__ = "customer_needs"
    __table_args__ = (
        UniqueConstraint("project_id", "id", name="uq_customer_needs_project_id"),
        ForeignKeyConstraint(
            ["project_id", "customer_id"],
            ["customers.project_id", "customers.id"],
            name="fk_customer_needs_customer",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["project_id", "session_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id"],
            name="fk_customer_needs_session",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "revision >= 1 AND dialog_generation >= 0", name="ck_customer_needs_revision"
        ),
        CheckConstraint(
            "status IN ('active', 'resolved', 'closed')", name="ck_customer_needs_status"
        ),
        Index("ix_customer_needs_customer", "project_id", "customer_id", "created_at", "id"),
        Index(
            "uq_customer_needs_active_context",
            "project_id",
            "session_id",
            "dialog_generation",
            unique=True,
            postgresql_where=text("status = 'active'"),
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    customer_id: Mapped[str] = mapped_column(String(36), nullable=False)
    session_id: Mapped[str] = mapped_column(String(100), nullable=False)
    dialog_generation: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="active")
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    description: Mapped[str] = mapped_column(String(4000), nullable=False, default="")
    parameters: Mapped[dict[str, Any]] = mapped_column(
        RedactedJSONB(), nullable=False, default=dict
    )
    facts: Mapped[list[dict[str, Any]]] = mapped_column(
        RedactedJSONB(), nullable=False, default=list
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class LeadProposal(Base):
    """A server-bound preview; preparation never inserts a confirmed Lead."""

    __tablename__ = "lead_proposals"
    __table_args__ = (
        UniqueConstraint("project_id", "id", name="uq_lead_proposals_project_id"),
        ForeignKeyConstraint(
            ["project_id", "session_id", "presentation_message_id"],
            ["chat_messages.project_id", "chat_messages.session_id", "chat_messages.id"],
            name="fk_lead_proposals_presentation",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "customer_id"],
            ["customers.project_id", "customers.id"],
            name="fk_lead_proposals_customer",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["project_id", "session_id", "channel_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id", "dialog_sessions.channel_id"],
            name="fk_lead_proposals_session_channel",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "identity_id", "customer_id"],
            [
                "customer_identities.project_id",
                "customer_identities.id",
                "customer_identities.customer_id",
            ],
            name="fk_lead_proposals_identity",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "need_id"],
            ["customer_needs.project_id", "customer_needs.id"],
            name="fk_lead_proposals_need",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "collection_id", "customer_id"],
            [
                "customer_contact_collections.project_id",
                "customer_contact_collections.id",
                "customer_contact_collections.customer_id",
            ],
            name="fk_lead_proposals_collection",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "revision >= 1 AND dialog_generation >= 0 AND contact_revision >= 1",
            name="ck_lead_proposals_revision",
        ),
        CheckConstraint(
            "status IN ('pending', 'confirmed', 'cancelled', 'expired')",
            name="ck_lead_proposals_status",
        ),
        Index("ix_lead_proposals_customer", "project_id", "customer_id", "created_at", "id"),
        Index("ix_lead_proposals_action", "project_id", "action_token_hash"),
        Index(
            "uq_lead_proposals_pending_context",
            "project_id",
            "session_id",
            "dialog_generation",
            unique=True,
            postgresql_where=text("status = 'pending'"),
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    customer_id: Mapped[str] = mapped_column(String(36), nullable=False)
    session_id: Mapped[str] = mapped_column(String(100), nullable=False)
    channel_id: Mapped[str] = mapped_column(String(100), nullable=False)
    identity_id: Mapped[str] = mapped_column(String(36), nullable=False)
    collection_id: Mapped[str] = mapped_column(String(36), nullable=False)
    need_id: Mapped[str] = mapped_column(String(36), nullable=False)
    dialog_generation: Mapped[int] = mapped_column(Integer, nullable=False)
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="pending")
    need: Mapped[str] = mapped_column(String(4000), nullable=False)
    items: Mapped[list[dict[str, Any]]] = mapped_column(
        RedactedJSONB(), nullable=False, default=list
    )
    parameters: Mapped[dict[str, Any]] = mapped_column(
        RedactedJSONB(), nullable=False, default=dict
    )
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    contact_revision: Mapped[int] = mapped_column(Integer, nullable=False)
    private_buyer_snapshot: Mapped[dict[str, Any]] = mapped_column(JSONB(), nullable=False)
    action_token_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    action_token_encrypted: Mapped[str] = mapped_column(Text, nullable=False)
    source_inbox_id: Mapped[str] = mapped_column(String(36), nullable=False)
    source_scenario_id: Mapped[str] = mapped_column(String(100), nullable=False)
    source_node_id: Mapped[str] = mapped_column(String(100), nullable=False)
    presentation_text: Mapped[str] = mapped_column(Text, nullable=False)
    presentation_message_id: Mapped[str | None] = mapped_column(String(36))
    question_presented_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    question_suspended_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    presentation_transport: Mapped[str | None] = mapped_column(String(32))
    accepted_action_source: Mapped[str | None] = mapped_column(String(32))
    accepted_action_id: Mapped[str | None] = mapped_column(String(200))
    confirmed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )
