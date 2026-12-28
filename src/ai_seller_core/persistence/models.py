from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import uuid4

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKey,
    ForeignKeyConstraint,
    Index,
    Integer,
    Numeric,
    PrimaryKeyConstraint,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
    true,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from ai_seller_core.persistence.application_models import (
    AuditLog as AuditLog,
)
from ai_seller_core.persistence.application_models import (
    Escalation as Escalation,
)
from ai_seller_core.persistence.application_models import (
    Lead as Lead,
)
from ai_seller_core.persistence.application_models import (
    LeadItem as LeadItem,
)
from ai_seller_core.persistence.application_models import (
    LlmCall as LlmCall,
)
from ai_seller_core.persistence.application_models import (
    ProjectDeletionRequest as ProjectDeletionRequest,
)
from ai_seller_core.persistence.application_models import (
    ToolExecution as ToolExecution,
)
from ai_seller_core.persistence.application_models import (
    UsageCounter as UsageCounter,
)
from ai_seller_core.persistence.base import Base
from ai_seller_core.persistence.billing_models import (
    AgentSlot as AgentSlot,
)
from ai_seller_core.persistence.billing_models import (
    DancoinBalance as DancoinBalance,
)
from ai_seller_core.persistence.billing_models import (
    DancoinPackage as DancoinPackage,
)
from ai_seller_core.persistence.billing_models import (
    DancoinReservation as DancoinReservation,
)
from ai_seller_core.persistence.billing_models import (
    DancoinTransaction as DancoinTransaction,
)
from ai_seller_core.persistence.billing_models import (
    Invoice as Invoice,
)
from ai_seller_core.persistence.billing_models import (
    LlmModel as LlmModel,
)
from ai_seller_core.persistence.billing_models import (
    Payment as Payment,
)
from ai_seller_core.persistence.billing_models import (
    PaymentEvent as PaymentEvent,
)
from ai_seller_core.persistence.billing_models import (
    Subscription as Subscription,
)
from ai_seller_core.persistence.billing_models import (
    TariffPlan as TariffPlan,
)
from ai_seller_core.persistence.billing_models import (
    UsageRecord as UsageRecord,
)
from ai_seller_core.persistence.catalog_models import (
    CatalogImport as CatalogImport,
)
from ai_seller_core.persistence.catalog_models import (
    CatalogImportError as CatalogImportError,
)
from ai_seller_core.persistence.catalog_models import (
    CatalogSource as CatalogSource,
)
from ai_seller_core.persistence.catalog_models import (
    Customer as Customer,
)
from ai_seller_core.persistence.catalog_models import (
    CustomerConsentVersion as CustomerConsentVersion,
)
from ai_seller_core.persistence.catalog_models import (
    CustomerContactCollection as CustomerContactCollection,
)
from ai_seller_core.persistence.catalog_models import (
    CustomerIdentity as CustomerIdentity,
)
from ai_seller_core.persistence.catalog_models import (
    KbChunk as KbChunk,
)
from ai_seller_core.persistence.catalog_models import (
    KbDocument as KbDocument,
)
from ai_seller_core.persistence.catalog_models import (
    KnowledgeGeneration as KnowledgeGeneration,
)
from ai_seller_core.persistence.catalog_models import (
    Product as Product,
)
from ai_seller_core.persistence.catalog_models import (
    ProjectKnowledgeSettings as ProjectKnowledgeSettings,
)
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogEmbeddingCache as CatalogEmbeddingCache,
)
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogGeneration as CatalogGeneration,
)
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogImportStaging as CatalogImportStaging,
)
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogIndexOperation as CatalogIndexOperation,
)
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogSearchRateLimit as CatalogSearchRateLimit,
)
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogSettings as CatalogSettings,
)
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogUploadPart as CatalogUploadPart,
)
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogUploadSession as CatalogUploadSession,
)
from ai_seller_core.persistence.catalog_pipeline_models import (
    KnowledgeIndexOperation as KnowledgeIndexOperation,
)
from ai_seller_core.persistence.safe_json import (
    PrivacyRedactedJSONB,
    RedactedJSONB,
    RedactedText,
)


def new_id() -> str:
    return str(uuid4())


class Account(Base):
    __tablename__ = "accounts"

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    status: Mapped[str] = mapped_column(String(32), nullable=False)


class AccountIdentity(Base):
    __tablename__ = "account_identities"
    __table_args__ = (
        UniqueConstraint(
            "identity_provider",
            "external_account_id",
            name="uq_account_identities_provider_external_id",
        ),
        Index("ix_account_identities_account_id", "account_id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    account_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey(
            "accounts.id",
            name="fk_account_identities_account_id_accounts",
            ondelete="RESTRICT",
        ),
        nullable=False,
    )
    identity_provider: Mapped[str] = mapped_column(String(100), nullable=False)
    external_account_id: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class User(Base):
    __tablename__ = "users"

    id: Mapped[str] = mapped_column(Text, primary_key=True, default=new_id)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class ApiIdempotencyRecord(Base):
    __tablename__ = "api_idempotency_records"
    __table_args__ = (
        UniqueConstraint(
            "scope",
            "operation",
            "key_hash",
            name="uq_api_idempotency_scope_operation_key",
        ),
        Index("ix_api_idempotency_expires_at", "expires_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    scope: Mapped[str] = mapped_column(String(100), nullable=False)
    operation: Mapped[str] = mapped_column(String(80), nullable=False)
    key_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    response_data: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)


class UserIdentity(Base):
    __tablename__ = "user_identities"
    __table_args__ = (
        UniqueConstraint(
            "identity_provider",
            "external_user_id",
            name="uq_user_identities_provider_external_id",
        ),
        Index("ix_user_identities_user_id", "user_id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    user_id: Mapped[str] = mapped_column(
        Text,
        ForeignKey("users.id", name="fk_user_identities_user_id_users", ondelete="RESTRICT"),
        nullable=False,
    )
    identity_provider: Mapped[str] = mapped_column(String(100), nullable=False)
    external_user_id: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class AccountMembership(Base):
    __tablename__ = "account_memberships"
    __table_args__ = (
        UniqueConstraint("account_id", "user_id", name="uq_account_memberships_account_user"),
        UniqueConstraint("id", "account_id", name="uq_account_memberships_id_account_id"),
        CheckConstraint(
            "role IN ('owner', 'admin', 'operator')",
            name="ck_account_memberships_role",
        ),
        CheckConstraint(
            "status IN ('active', 'disabled')",
            name="ck_account_memberships_status",
        ),
        CheckConstraint(
            "role <> 'owner' OR status = 'active'",
            name="ck_account_memberships_owner_active",
        ),
        Index("ix_account_memberships_user_id", "user_id"),
        Index(
            "uq_account_memberships_one_owner",
            "account_id",
            unique=True,
            postgresql_where=text("role = 'owner'"),
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    account_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("accounts.id", ondelete="RESTRICT"), nullable=False
    )
    user_id: Mapped[str] = mapped_column(
        Text,
        ForeignKey("users.id", name="fk_account_memberships_user_id_users", ondelete="RESTRICT"),
        nullable=False,
    )
    role: Mapped[str] = mapped_column(String(32), nullable=False)
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, default="active", server_default="active"
    )


class RefreshTokenSession(Base):
    __tablename__ = "refresh_token_sessions"
    __table_args__ = (
        UniqueConstraint("token_hash", name="uq_refresh_token_sessions_token_hash"),
        Index("ix_refresh_token_sessions_family_id", "family_id"),
        Index("ix_refresh_token_sessions_user_account", "user_id", "account_id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    token_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    family_id: Mapped[str] = mapped_column(String(36), nullable=False)
    identity_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("user_identities.id", ondelete="RESTRICT"),
        nullable=False,
    )
    user_id: Mapped[str] = mapped_column(
        Text,
        ForeignKey("users.id", name="fk_refresh_token_sessions_user_id_users", ondelete="RESTRICT"),
        nullable=False,
    )
    account_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey("accounts.id", ondelete="RESTRICT"),
        nullable=False,
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    revoked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    replaced_by_hash: Mapped[str | None] = mapped_column(String(64))


class ProjectOperator(Base):
    __tablename__ = "project_operators"
    __table_args__ = (
        ForeignKeyConstraint(
            ["project_id", "account_id"],
            ["projects.id", "projects.account_id"],
            name="fk_project_operators_project_account",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["membership_id", "account_id"],
            ["account_memberships.id", "account_memberships.account_id"],
            name="fk_project_operators_membership_account",
            ondelete="RESTRICT",
        ),
        UniqueConstraint(
            "project_id",
            "membership_id",
            name="uq_project_operators_project_membership",
        ),
        CheckConstraint(
            "status IN ('active', 'disabled')",
            name="ck_project_operators_status",
        ),
        Index("ix_project_operators_membership_id", "membership_id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    account_id: Mapped[str] = mapped_column(String(36), nullable=False)
    project_id: Mapped[str] = mapped_column(String(36), nullable=False)
    membership_id: Mapped[str] = mapped_column(String(36), nullable=False)
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, default="active", server_default="active"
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


class DialogOperatorAssignment(Base):
    __tablename__ = "dialog_operator_assignments"
    __table_args__ = (
        ForeignKeyConstraint(
            ["project_id", "session_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id"],
            name="fk_dialog_operator_assignments_project_session",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "account_id"],
            ["projects.id", "projects.account_id"],
            name="fk_dialog_operator_assignments_project_account",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["membership_id", "account_id"],
            ["account_memberships.id", "account_memberships.account_id"],
            name="fk_dialog_operator_assignments_membership_account",
            ondelete="RESTRICT",
        ),
        UniqueConstraint(
            "membership_id",
            name="uq_dialog_operator_assignments_membership_id",
        ),
        Index(
            "ix_dialog_operator_assignments_account_project",
            "account_id",
            "project_id",
        ),
    )

    session_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    account_id: Mapped[str] = mapped_column(String(36), nullable=False)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    membership_id: Mapped[str] = mapped_column(String(36), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class AccountEntitlement(Base):
    __tablename__ = "entitlements"
    __table_args__ = (
        UniqueConstraint("account_id", name="uq_entitlements_account_id"),
        CheckConstraint(
            "max_projects IS NULL OR max_projects >= 0",
            name="ck_entitlements_max_projects_nonnegative",
        ),
        CheckConstraint(
            "max_catalog_sources_per_project IS NULL OR max_catalog_sources_per_project >= 0",
            name="ck_entitlements_max_catalog_sources_nonnegative",
        ),
        CheckConstraint(
            "max_products_per_project IS NULL OR max_products_per_project >= 0",
            name="ck_entitlements_max_products_nonnegative",
        ),
        CheckConstraint(
            "max_kb_documents_per_project IS NULL OR max_kb_documents_per_project >= 0",
            name="ck_entitlements_max_kb_documents_nonnegative",
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    account_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("accounts.id", ondelete="RESTRICT"), nullable=False
    )
    catalog_import_enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=true()
    )
    knowledge_base_enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=true()
    )
    multi_channel_enabled: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=True, server_default=true()
    )
    max_projects: Mapped[int | None] = mapped_column(Integer)
    max_catalog_sources_per_project: Mapped[int | None] = mapped_column(
        Integer, default=1, server_default="1"
    )
    max_products_per_project: Mapped[int | None] = mapped_column(Integer)
    max_kb_documents_per_project: Mapped[int | None] = mapped_column(Integer)
    snapshot: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default="'{}'::jsonb"
    )
    expires_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class Project(Base):
    __tablename__ = "projects"
    __table_args__ = (
        UniqueConstraint("id", "account_id", name="uq_projects_id_account_id"),
        Index("ix_projects_account_id", "account_id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    account_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("accounts.id", ondelete="RESTRICT"), nullable=False
    )
    locale: Mapped[str] = mapped_column(String(32), nullable=False)
    timezone: Mapped[str] = mapped_column(String(64), nullable=False)
    settings: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(String(32), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )

    @property
    def currency(self) -> str | None:
        value = self.settings.get("currency")
        return value if isinstance(value, str) else None


class ProjectDialogSettings(Base):
    __tablename__ = "project_dialog_settings"
    __table_args__ = (
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_project_dialog_settings_project",
            ondelete="CASCADE",
        ),
        PrimaryKeyConstraint(
            "project_id",
            "revision",
            name="pk_project_dialog_settings",
        ),
        CheckConstraint("revision >= 1", name="ck_project_dialog_settings_revision_positive"),
        CheckConstraint(
            "jsonb_typeof(settings) = 'object'",
            name="ck_project_dialog_settings_object",
        ),
    )

    project_id: Mapped[str] = mapped_column(String(36), nullable=False)
    revision: Mapped[int] = mapped_column(Integer, nullable=False)
    settings: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
    )
    created_by: Mapped[str | None] = mapped_column(String(36), nullable=True)


class TenantSecret(Base):
    __tablename__ = "tenant_secrets"
    __table_args__ = (
        UniqueConstraint(
            "account_id", "provider", "name", name="uq_tenant_secrets_account_provider_name"
        ),
        CheckConstraint(
            "value_format IN ('json', 'scalar')",
            name="ck_tenant_secrets_value_format",
        ),
        Index("ix_tenant_secrets_account_provider", "account_id", "provider"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    account_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("accounts.id", ondelete="CASCADE"), nullable=False
    )
    provider: Mapped[str] = mapped_column(String(32), nullable=False)
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    encrypted_value: Mapped[str] = mapped_column(Text, nullable=False)
    encryption_context: Mapped[str] = mapped_column(String(512), nullable=False)
    value_format: Mapped[str] = mapped_column(
        String(16), nullable=False, default="json", server_default="json"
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


class DialogOperatorReadCursor(Base):
    __tablename__ = "dialog_operator_read_cursors"
    __table_args__ = (
        ForeignKeyConstraint(
            ["project_id", "account_id"],
            ["projects.id", "projects.account_id"],
            name="fk_dialog_operator_read_cursors_project_account",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["project_id", "session_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id"],
            name="fk_dialog_operator_read_cursors_dialog",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["membership_id", "account_id"],
            ["account_memberships.id", "account_memberships.account_id"],
            name="fk_dialog_operator_read_cursors_membership",
            ondelete="CASCADE",
        ),
        UniqueConstraint(
            "membership_id",
            "session_id",
            name="uq_dialog_operator_read_cursors_membership_session",
        ),
        Index(
            "ix_dialog_operator_read_cursors_project_dialog",
            "project_id",
            "session_id",
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    account_id: Mapped[str] = mapped_column(String(36), nullable=False)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    session_id: Mapped[str] = mapped_column(String(100), nullable=False)
    membership_id: Mapped[str] = mapped_column(String(36), nullable=False)
    last_message_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    last_read_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class Channel(Base):
    __tablename__ = "channels"
    __table_args__ = (
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_channels_project_id_projects",
            ondelete="RESTRICT",
        ),
        UniqueConstraint("max_bot_id", name="uq_channels_max_bot_id"),
        PrimaryKeyConstraint("project_id", "channel_id", name="pk_channels"),
    )

    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    channel_id: Mapped[str] = mapped_column(String(100), nullable=False)
    provider: Mapped[str] = mapped_column(
        String(32), nullable=False, default="max", server_default="max"
    )
    credential_secret_id: Mapped[str | None] = mapped_column(
        String(36), ForeignKey("tenant_secrets.id", ondelete="SET NULL"), nullable=True
    )
    webhook_secret_id: Mapped[str | None] = mapped_column(
        String(36), ForeignKey("tenant_secrets.id", ondelete="SET NULL"), nullable=True
    )
    max_bot_id: Mapped[str | None] = mapped_column(String(100), nullable=True)
    max_bot_access_token_encrypted: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )
    max_webhook_secret_encrypted: Mapped[str | None] = mapped_column(
        Text,
        nullable=True,
    )
    webhook_secret_hash: Mapped[str | None] = mapped_column(String(255), nullable=True)
    max_webhook_registered_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True),
        nullable=True,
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


class Agent(Base):
    __tablename__ = "agents"
    __table_args__ = (
        UniqueConstraint("project_id", name="uq_agents_project_id"),
        UniqueConstraint("project_id", "id", name="uq_agents_project_id_id"),
        CheckConstraint(
            "status IN ('draft', 'active', 'paused', 'disabled')",
            name="ck_agents_status",
        ),
        ForeignKeyConstraint(
            ["project_id", "id", "active_release_id"],
            ["agent_releases.project_id", "agent_releases.agent_id", "agent_releases.id"],
            name="fk_agents_active_release",
            ondelete="RESTRICT",
            use_alter=True,
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    project_id: Mapped[str] = mapped_column(
        String(100), ForeignKey("projects.id", ondelete="RESTRICT"), nullable=False
    )
    status: Mapped[str] = mapped_column(
        String(32), nullable=False, default="draft", server_default="draft"
    )
    active_release_id: Mapped[str | None] = mapped_column(String(36))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class AgentDraft(Base):
    __tablename__ = "agent_drafts"
    __table_args__ = (
        CheckConstraint("jsonb_typeof(config) = 'object'", name="ck_agent_drafts_config_object"),
        CheckConstraint("jsonb_typeof(layout) = 'object'", name="ck_agent_drafts_layout_object"),
        CheckConstraint("revision > 0", name="ck_agent_drafts_revision_positive"),
        ForeignKeyConstraint(
            ["project_id", "agent_id"],
            ["agents.project_id", "agents.id"],
            name="fk_agent_drafts_agent",
            ondelete="CASCADE",
        ),
    )

    project_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    agent_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    revision: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default=text("1")
    )
    config: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    layout: Mapped[dict[str, Any]] = mapped_column(
        JSONB,
        nullable=False,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class AgentTestSession(Base):
    __tablename__ = "agent_test_sessions"
    __table_args__ = (
        UniqueConstraint(
            "project_id",
            "agent_id",
            "created_by_user_id",
            name="uq_agent_test_sessions_project_agent_user",
        ),
        Index("ix_agent_test_sessions_last_activity_at", "last_activity_at"),
        ForeignKeyConstraint(
            ["project_id", "agent_id"],
            ["agents.project_id", "agents.id"],
            name="fk_agent_test_sessions_agent",
            ondelete="CASCADE",
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    agent_id: Mapped[str] = mapped_column(String(36), nullable=False)
    created_by_user_id: Mapped[str] = mapped_column(
        Text,
        ForeignKey("users.id", name="fk_agent_test_sessions_user", ondelete="RESTRICT"),
        nullable=False,
    )
    current_run_id: Mapped[str] = mapped_column(String(36), nullable=False, default=new_id)
    is_paused: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    last_activity_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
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


class AgentTestMessage(Base):
    __tablename__ = "agent_test_messages"
    __table_args__ = (
        CheckConstraint(
            "llm_cursor IS NULL OR (role = 'assistant' AND "
            "jsonb_typeof(llm_cursor) = 'object' AND "
            "llm_cursor ?& ARRAY['scenario_id', 'node_id'] AND "
            "llm_cursor - ARRAY['scenario_id', 'node_id'] = '{}'::jsonb AND "
            "jsonb_typeof(llm_cursor->'scenario_id') = 'string' AND "
            "jsonb_typeof(llm_cursor->'node_id') = 'string' AND "
            "length(llm_cursor->>'scenario_id') > 0 AND length(llm_cursor->>'node_id') > 0)",
            name="ck_agent_test_messages_llm_cursor",
        ),
        CheckConstraint(
            "role IN ('user', 'assistant')",
            name="ck_agent_test_messages_role",
        ),
        CheckConstraint(
            "status IN ('pending', 'processing', 'succeeded', 'failed')",
            name="ck_agent_test_messages_status",
        ),
        CheckConstraint(
            "(role = 'user' AND draft_revision IS NULL) OR "
            "(role = 'assistant' AND draft_revision IS NOT NULL AND draft_revision > 0)",
            name="ck_agent_test_messages_draft_revision",
        ),
        CheckConstraint(
            "(input_tokens IS NULL OR input_tokens >= 0) AND "
            "(output_tokens IS NULL OR output_tokens >= 0) AND "
            "(dancoin_cost IS NULL OR dancoin_cost >= 0)",
            name="ck_agent_test_messages_usage_nonnegative",
        ),
        CheckConstraint(
            "role = 'assistant' OR "
            "(input_tokens IS NULL AND output_tokens IS NULL AND dancoin_cost IS NULL)",
            name="ck_agent_test_messages_usage_assistant_only",
        ),
        Index("ix_agent_test_messages_session_created", "test_session_id", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    test_session_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey(
            "agent_test_sessions.id",
            name="fk_agent_test_messages_session",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    run_id: Mapped[str] = mapped_column(String(36), nullable=False)
    role: Mapped[str] = mapped_column(String(16), nullable=False)
    content: Mapped[str] = mapped_column(RedactedText, nullable=False)
    status: Mapped[str] = mapped_column(
        String(24), nullable=False, default="pending", server_default="pending"
    )
    draft_revision: Mapped[int | None] = mapped_column(Integer)
    llm_cursor: Mapped[dict[str, str] | None] = mapped_column(JSONB(none_as_null=True))
    handoff_preview_reason: Mapped[str | None] = mapped_column(Text)
    failure_code: Mapped[str | None] = mapped_column(String(100))
    input_tokens: Mapped[int | None] = mapped_column(BigInteger)
    output_tokens: Mapped[int | None] = mapped_column(BigInteger)
    dancoin_cost: Mapped[Decimal | None] = mapped_column(Numeric(12, 2))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class AgentRelease(Base):
    __tablename__ = "agent_releases"
    __table_args__ = (
        CheckConstraint(
            "jsonb_typeof(snapshot) = 'object'",
            name="ck_agent_releases_snapshot_object",
        ),
        CheckConstraint("version > 0", name="ck_agent_releases_version_positive"),
        ForeignKeyConstraint(
            ["project_id", "agent_id"],
            ["agents.project_id", "agents.id"],
            name="fk_agent_releases_agent",
            ondelete="RESTRICT",
        ),
        UniqueConstraint("agent_id", "version", name="uq_agent_releases_agent_version"),
        UniqueConstraint("project_id", "id", name="uq_agent_releases_project_id_id"),
        UniqueConstraint(
            "project_id",
            "agent_id",
            "id",
            name="uq_agent_releases_project_agent_id",
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    agent_id: Mapped[str] = mapped_column(String(36), nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    snapshot: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class AgentReleaseRuntimeProjection(Base):
    __tablename__ = "agent_release_runtime_projections"
    __table_args__ = (
        Index(
            "ix_agent_release_runtime_projections_project_status",
            "project_id",
            "status",
        ),
        CheckConstraint(
            "status IN ('valid', 'failed')",
            name="ck_agent_release_runtime_projections_status",
        ),
        CheckConstraint(
            "target_schema_version > 0",
            name="ck_agent_release_runtime_projections_version_positive",
        ),
        CheckConstraint(
            "jsonb_typeof(projection) = 'object' OR projection IS NULL",
            name="ck_agent_release_runtime_projections_projection_object",
        ),
        ForeignKeyConstraint(
            ["project_id", "agent_id", "release_id"],
            ["agent_releases.project_id", "agent_releases.agent_id", "agent_releases.id"],
            name="fk_agent_release_runtime_projections_release",
            ondelete="CASCADE",
        ),
    )

    release_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    agent_id: Mapped[str] = mapped_column(String(36), nullable=False)
    target_schema_version: Mapped[int] = mapped_column(Integer, primary_key=True, nullable=False)
    source_snapshot_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    projection: Mapped[dict[str, Any] | None] = mapped_column(JSONB)
    migration_chain: Mapped[list[str]] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    diagnostic_code: Mapped[str | None] = mapped_column(String(100))
    diagnostic_message: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class BackgroundJob(Base):
    __tablename__ = "background_jobs"
    __table_args__ = (
        UniqueConstraint(
            "project_id",
            "idempotency_key",
            name="uq_background_jobs_project_idempotency",
        ),
        Index("ix_background_jobs_claim", "queue", "status", "available_at"),
        Index(
            "ix_background_jobs_status_available_priority",
            "status",
            "available_at",
            "priority",
        ),
        Index("ix_background_jobs_project", "project_id"),
        Index("ix_background_jobs_project_kind_time", "project_id", "kind", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    project_id: Mapped[str] = mapped_column(
        String(100), ForeignKey("projects.id", ondelete="RESTRICT"), nullable=False
    )
    queue: Mapped[str] = mapped_column(String(40), nullable=False)
    kind: Mapped[str] = mapped_column(String(80), nullable=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="pending")
    payload: Mapped[dict[str, Any]] = mapped_column(RedactedJSONB(), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(200), nullable=False)
    correlation_id: Mapped[str] = mapped_column(String(100), nullable=False)
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    max_attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=8)
    priority: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    lease_owner: Mapped[str | None] = mapped_column(String(100))
    lease_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    last_error: Mapped[str | None] = mapped_column(RedactedText())
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class AgentTestChatEvent(Base):
    __tablename__ = "agent_test_chat_events"
    __table_args__ = (
        CheckConstraint(
            "event_type IN "
            "('test.session.updated', 'test.message.created', "
            "'test.operation.updated')",
            name="ck_agent_test_chat_events_type",
        ),
        CheckConstraint(
            "(event_type = 'test.session.updated' AND message_id IS NULL "
            "AND operation_id IS NULL AND status IS NULL) OR "
            "(event_type = 'test.message.created' AND message_id IS NOT NULL "
            "AND operation_id IS NULL AND status IS NULL) OR "
            "(event_type = 'test.operation.updated' AND message_id IS NULL "
            "AND operation_id IS NOT NULL AND status IS NOT NULL)",
            name="ck_agent_test_chat_events_payload",
        ),
        CheckConstraint(
            "status IS NULL OR status IN ('queued', 'processing', 'succeeded', 'failed')",
            name="ck_agent_test_chat_events_operation_status",
        ),
        Index(
            "ix_agent_test_chat_events_created",
            "created_at",
            "id",
        ),
        Index(
            "ix_agent_test_chat_events_session_created",
            "test_session_id",
            "created_at",
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    test_session_id: Mapped[str] = mapped_column(
        String(36),
        ForeignKey(
            "agent_test_sessions.id",
            name="fk_agent_test_chat_events_session",
            ondelete="CASCADE",
        ),
        nullable=False,
    )
    event_type: Mapped[str] = mapped_column(String(80), nullable=False)
    message_id: Mapped[str | None] = mapped_column(
        String(36),
        ForeignKey(
            "agent_test_messages.id",
            name="fk_agent_test_chat_events_message",
            ondelete="CASCADE",
        ),
    )
    operation_id: Mapped[str | None] = mapped_column(
        String(36),
        ForeignKey(
            "background_jobs.id",
            name="fk_agent_test_chat_events_operation",
            ondelete="CASCADE",
        ),
    )
    status: Mapped[str | None] = mapped_column(String(24))
    error_code: Mapped[str | None] = mapped_column(String(100))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class InboxEvent(Base):
    __tablename__ = "inbox"
    __table_args__ = (
        UniqueConstraint(
            "project_id",
            "channel_id",
            "provider_event_id",
            name="uq_inbox_project_channel_event",
        ),
        Index("ix_inbox_project", "project_id"),
        ForeignKeyConstraint(
            ["project_id", "channel_id"],
            ["channels.project_id", "channels.channel_id"],
            name="fk_inbox_project_channel",
            ondelete="RESTRICT",
        ),
    )
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    project_id: Mapped[str] = mapped_column(
        String(100), ForeignKey("projects.id", ondelete="RESTRICT"), nullable=False
    )
    channel_id: Mapped[str] = mapped_column(String(100), nullable=False)
    provider_event_id: Mapped[str] = mapped_column(String(200), nullable=False)
    event_type: Mapped[str] = mapped_column(String(80), nullable=False)
    normalized_event: Mapped[dict[str, Any]] = mapped_column(RedactedJSONB(), nullable=False)
    session_id: Mapped[str | None] = mapped_column(
        String(100), ForeignKey("dialog_sessions.id", ondelete="SET NULL")
    )
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="received")
    correlation_id: Mapped[str] = mapped_column(String(100), nullable=False)
    received_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    processed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )
    last_error: Mapped[str | None] = mapped_column(RedactedText())


class OutboxMessage(Base):
    __tablename__ = "outbox"
    __table_args__ = (
        UniqueConstraint(
            "project_id",
            "idempotency_key",
            name="uq_outbox_project_idempotency",
        ),
        Index("ix_outbox_delivery", "status", "available_at"),
        Index("ix_outbox_project", "project_id"),
        ForeignKeyConstraint(
            ["project_id", "session_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id"],
            name="fk_outbox_project_session",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "channel_id"],
            ["channels.project_id", "channels.channel_id"],
            name="fk_outbox_project_channel",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "session_id", "chat_message_id"],
            ["chat_messages.project_id", "chat_messages.session_id", "chat_messages.id"],
            name="fk_outbox_project_session_chat_message",
            ondelete="CASCADE",
        ),
    )
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    channel_id: Mapped[str] = mapped_column(String(100), nullable=False)
    session_id: Mapped[str] = mapped_column(String(100), nullable=False)
    chat_message_id: Mapped[str | None] = mapped_column(String(36))
    kind: Mapped[str] = mapped_column(
        String(80), nullable=False, default="outbound_message", server_default="outbound_message"
    )
    destination: Mapped[str] = mapped_column(String(200), nullable=False)
    aggregate_id: Mapped[str] = mapped_column(String(100), nullable=False)
    idempotency_key: Mapped[str] = mapped_column(String(200), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(RedactedJSONB(), nullable=False)
    status: Mapped[str] = mapped_column(String(24), nullable=False, default="pending")
    attempts: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    deadline_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    remote_message_id: Mapped[str | None] = mapped_column(String(200))
    last_error: Mapped[str | None] = mapped_column(RedactedText())
    delivery_reason: Mapped[str | None] = mapped_column(String(100))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class DialogSession(Base):
    __tablename__ = "dialog_sessions"
    __table_args__ = (
        UniqueConstraint("project_id", "id", name="uq_dialog_sessions_project_id_id"),
        UniqueConstraint(
            "project_id",
            "id",
            "channel_id",
            name="uq_dialog_sessions_project_id_channel_id",
        ),
        CheckConstraint("state IN ('active', 'closed')", name="ck_dialog_sessions_state"),
        CheckConstraint(
            "close_reason IS NULL OR close_reason IN ('max_chat_closed', 'idle_ttl', 'manual')",
            name="ck_dialog_sessions_close_reason",
        ),
        CheckConstraint("reopen_count >= 0", name="ck_dialog_sessions_reopen_count"),
        CheckConstraint("lease_fence >= 0", name="ck_dialog_sessions_lease_fence"),
        CheckConstraint("version >= 0", name="ck_dialog_sessions_version"),
        CheckConstraint(
            "(active_scenario_id IS NULL) = (active_node_id IS NULL)",
            name="ck_dialog_sessions_active_node_cursor_pair",
        ),
        ForeignKeyConstraint(
            ["project_id", "customer_record_id"],
            ["customers.project_id", "customers.id"],
            name="fk_dialog_sessions_project_customer_record",
            ondelete="RESTRICT",
        ),
        Index("ix_dialog_sessions_customer_record", "project_id", "customer_record_id"),
        ForeignKeyConstraint(
            ["project_id", "release_id"],
            ["agent_releases.project_id", "agent_releases.id"],
            name="fk_dialog_sessions_project_release",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "channel_id"],
            ["channels.project_id", "channels.channel_id"],
            name="fk_dialog_sessions_project_channel",
            ondelete="RESTRICT",
        ),
        Index(
            "ix_dialog_sessions_active_lookup",
            "project_id",
            "channel_id",
            "external_chat_id",
            unique=True,
        ),
        Index(
            "ix_dialog_sessions_closed_resume",
            "project_id",
            "channel_id",
            "customer_id",
            "state",
        ),
    )
    id: Mapped[str] = mapped_column(String(100), primary_key=True)
    project_id: Mapped[str] = mapped_column(
        String(100), ForeignKey("projects.id", ondelete="RESTRICT"), nullable=False, index=True
    )
    channel_id: Mapped[str] = mapped_column(String(100), nullable=False)
    customer_id: Mapped[str] = mapped_column(String(100), nullable=False)
    external_chat_id: Mapped[str] = mapped_column(String(200), nullable=False)
    customer_record_id: Mapped[str | None] = mapped_column(String(36), nullable=True)
    release_id: Mapped[str] = mapped_column(String(100), nullable=False)
    state: Mapped[str] = mapped_column(
        String(32), nullable=False, default="active", server_default="active"
    )
    variables: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    active_scenario_id: Mapped[str | None] = mapped_column(String(100))
    active_node_id: Mapped[str | None] = mapped_column(String(100))
    last_activity_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    closed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    close_reason: Mapped[str | None] = mapped_column(String(64))
    closed_by: Mapped[str | None] = mapped_column(String(100))
    reopen_count: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default="0"
    )
    lease_owner: Mapped[str | None] = mapped_column(String(100))
    lease_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    lease_fence: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=0, server_default="0")
    automation_paused: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default="false"
    )
    automation_resume_at: Mapped[datetime | None] = mapped_column(
        DateTime(timezone=True), nullable=True
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class DialogVariable(Base):
    __tablename__ = "dialog_variables"
    __table_args__ = (
        CheckConstraint(
            "value_type IN ('string', 'integer', 'decimal', 'boolean')",
            name="ck_dialog_variables_value_type",
        ),
        ForeignKeyConstraint(
            ["project_id", "session_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id"],
            name="fk_dialog_variables_session",
            ondelete="CASCADE",
        ),
        UniqueConstraint(
            "project_id",
            "session_id",
            "key",
            name="uq_dialog_variables_project_session_key",
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    session_id: Mapped[str] = mapped_column(String(100), nullable=False)
    key: Mapped[str] = mapped_column(String(200), nullable=False)
    value_type: Mapped[str] = mapped_column(String(32), nullable=False)
    value_jsonb: Mapped[Any] = mapped_column(JSONB, nullable=False)
    source_scenario_id: Mapped[str] = mapped_column(String(100), nullable=False)
    source_node_id: Mapped[str] = mapped_column(String(100), nullable=False)
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class DomainEvent(Base):
    __tablename__ = "domain_events"
    __table_args__ = (
        CheckConstraint("event_type <> ''", name="ck_domain_events_event_type"),
        CheckConstraint("schema_version > 0", name="ck_domain_events_schema_version"),
        CheckConstraint(
            "jsonb_typeof(tenant_ids) = 'object'",
            name="ck_domain_events_tenant_ids_object",
        ),
        CheckConstraint("jsonb_typeof(payload) = 'object'", name="ck_domain_events_payload_object"),
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_domain_events_project",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "session_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id"],
            name="fk_domain_events_project_session",
            ondelete="RESTRICT",
        ),
        Index(
            "ix_domain_events_project_session_occurred",
            "project_id",
            "session_id",
            "occurred_at",
        ),
        Index(
            "ix_domain_events_aggregate",
            "project_id",
            "aggregate_type",
            "aggregate_id",
            "occurred_at",
        ),
        Index(
            "ix_domain_events_project_time_type",
            "project_id",
            "occurred_at",
            "event_type",
        ),
        Index("ix_domain_events_occurred_at", "occurred_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    session_id: Mapped[str] = mapped_column(String(100), nullable=False)
    event_type: Mapped[str] = mapped_column(String(128), nullable=False)
    aggregate_type: Mapped[str] = mapped_column(String(64), nullable=False)
    aggregate_id: Mapped[str] = mapped_column(String(100), nullable=False)
    tenant_ids: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    schema_version: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1, server_default="1"
    )
    correlation_id: Mapped[str] = mapped_column(String(200), nullable=False)
    payload: Mapped[dict[str, Any]] = mapped_column(
        PrivacyRedactedJSONB(), nullable=False, default=dict
    )


class RealtimeTicket(Base):
    __tablename__ = "realtime_tickets"
    __table_args__ = (
        ForeignKeyConstraint(
            ["account_id"],
            ["accounts.id"],
            name="fk_realtime_tickets_account",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["user_id"],
            ["users.id"],
            name="fk_realtime_tickets_user",
            ondelete="CASCADE",
        ),
        UniqueConstraint("token_hash", name="uq_realtime_tickets_token_hash"),
        Index("ix_realtime_tickets_expires_at", "expires_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    account_id: Mapped[str] = mapped_column(String(36), nullable=False)
    user_id: Mapped[str] = mapped_column(String(36), nullable=False)
    token_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    used_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ChatMessage(Base):
    __tablename__ = "chat_messages"
    __table_args__ = (
        Index("ix_chat_messages_session_created", "session_id", "created_at"),
        Index("ix_chat_messages_project_created", "project_id", "created_at"),
        CheckConstraint(
            "role IN ('user', 'assistant', 'operator', 'system')",
            name="ck_chat_messages_role",
        ),
        CheckConstraint(
            "delivery_status IN "
            "('received', 'pending', 'sending', 'sent', 'retrying', "
            "'delivery_unknown', 'failed', 'not_required')",
            name="ck_chat_messages_delivery_status",
        ),
        UniqueConstraint(
            "project_id",
            "channel_id",
            "external_message_id",
            name="uq_chat_messages_external",
        ),
        UniqueConstraint(
            "project_id",
            "session_id",
            "id",
            name="uq_chat_messages_project_session_id",
        ),
        ForeignKeyConstraint(
            ["project_id", "session_id", "channel_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id", "dialog_sessions.channel_id"],
            name="fk_chat_messages_project_session_channel",
            ondelete="RESTRICT",
        ),
    )
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    session_id: Mapped[str] = mapped_column(String(100), nullable=False, index=True)
    channel_id: Mapped[str] = mapped_column(String(100), nullable=False)
    role: Mapped[str] = mapped_column(String(32), nullable=False)
    content: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False)
    external_message_id: Mapped[str | None] = mapped_column(String(200))
    delivery_status: Mapped[str] = mapped_column(String(32), nullable=False, default="pending")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class ScenarioTemplate(Base):
    __tablename__ = "scenario_templates"
    __table_args__ = (
        CheckConstraint(
            "template_type IN ('agent', 'scenario', 'skill')",
            name="ck_scenario_templates_template_type",
        ),
        CheckConstraint(
            "scope IN ('platform', 'project')",
            name="ck_scenario_templates_scope",
        ),
        CheckConstraint(
            "(scope = 'platform' AND project_id IS NULL) "
            "OR (scope = 'project' AND project_id IS NOT NULL)",
            name="ck_scenario_templates_scope_project",
        ),
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_scenario_templates_project",
            ondelete="RESTRICT",
        ),
        Index("ix_scenario_templates_project_id", "project_id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    template_type: Mapped[str] = mapped_column(
        String(16), nullable=False, default="scenario", server_default=text("'scenario'")
    )
    scope: Mapped[str] = mapped_column(String(16), nullable=False)
    project_id: Mapped[str | None] = mapped_column(String(100))
    name: Mapped[str] = mapped_column(String(200), nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class ScenarioTemplateVersion(Base):
    __tablename__ = "scenario_template_versions"
    __table_args__ = (
        CheckConstraint(
            "version > 0",
            name="ck_scenario_template_versions_version_positive",
        ),
        CheckConstraint(
            "kind IN ('single', 'bundle')",
            name="ck_scenario_template_versions_kind",
        ),
        CheckConstraint(
            "status IN ('draft', 'published')",
            name="ck_scenario_template_versions_status",
        ),
        CheckConstraint(
            "template_type IN ('agent', 'scenario', 'skill')",
            name="ck_scenario_template_versions_template_type",
        ),
        CheckConstraint(
            "jsonb_typeof(scenario_graph) = 'object'",
            name="ck_scenario_template_versions_graph_object",
        ),
        ForeignKeyConstraint(
            ["template_id"],
            ["scenario_templates.id"],
            name="fk_scenario_template_versions_template",
            ondelete="RESTRICT",
        ),
        UniqueConstraint(
            "template_id",
            "version",
            name="uq_scenario_template_versions_template_version",
        ),
        Index("ix_scenario_template_versions_template_id", "template_id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    template_id: Mapped[str] = mapped_column(String(36), nullable=False)
    version: Mapped[int] = mapped_column(Integer, nullable=False)
    template_type: Mapped[str] = mapped_column(
        String(16), nullable=False, default="scenario", server_default=text("'scenario'")
    )
    scenario_graph: Mapped[dict[str, Any]] = mapped_column(JSONB, nullable=False, default=dict)
    kind: Mapped[str] = mapped_column(
        String(16), nullable=False, default="single", server_default=text("'single'")
    )
    status: Mapped[str] = mapped_column(
        String(16), nullable=False, default="draft", server_default=text("'draft'")
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    published_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))

    @property
    def payload(self) -> dict[str, Any]:
        return self.scenario_graph


class ScenarioTemplateInstallation(Base):
    __tablename__ = "scenario_template_installations"
    __table_args__ = (
        CheckConstraint(
            "template_type IN ('agent', 'scenario', 'skill')",
            name="ck_scenario_template_installations_template_type",
        ),
        CheckConstraint(
            "jsonb_typeof(copied_scenario_ids) = 'array'",
            name="ck_scenario_template_installations_scenario_ids_array",
        ),
        CheckConstraint(
            "jsonb_typeof(copied_entity_ids) = 'array'",
            name="ck_scenario_template_installations_entity_ids_array",
        ),
        ForeignKeyConstraint(
            ["project_id", "agent_id"],
            ["agent_drafts.project_id", "agent_drafts.agent_id"],
            name="fk_scenario_template_installations_draft",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["source_template_id", "source_version"],
            ["scenario_template_versions.template_id", "scenario_template_versions.version"],
            name="fk_scenario_template_installations_version",
            ondelete="RESTRICT",
        ),
        Index(
            "ix_scenario_template_installations_project_agent",
            "project_id",
            "agent_id",
        ),
        Index(
            "ix_scenario_template_installations_source",
            "source_template_id",
            "source_version",
        ),
    )

    installation_id: Mapped[str] = mapped_column(String(36), primary_key=True, default=new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    agent_id: Mapped[str] = mapped_column(String(36), nullable=False)
    source_template_id: Mapped[str] = mapped_column(String(36), nullable=False)
    source_version: Mapped[int] = mapped_column(Integer, nullable=False)
    template_type: Mapped[str] = mapped_column(
        String(16), nullable=False, default="scenario", server_default=text("'scenario'")
    )
    copied_scenario_ids: Mapped[list[str]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    copied_entity_ids: Mapped[list[str]] = mapped_column(
        JSONB, nullable=False, default=list, server_default=text("'[]'::jsonb")
    )
    installed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
