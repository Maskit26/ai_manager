from datetime import datetime
from decimal import Decimal
from typing import Any
from uuid import uuid4

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    Computed,
    DateTime,
    Float,
    ForeignKeyConstraint,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from ai_seller_core.persistence.base import Base
from ai_seller_core.persistence.safe_json import PrivacyRedactedJSONB, PrivacyRedactedText


def _new_id() -> str:
    return str(uuid4())


class CatalogSource(Base):
    __tablename__ = "catalog_sources"
    __table_args__ = (
        UniqueConstraint("project_id", "id", name="uq_catalog_sources_project_id"),
        CheckConstraint("revision > 0", name="ck_catalog_sources_revision"),
        CheckConstraint("kind IN ('csv', 'xlsx')", name="ck_catalog_sources_kind"),
        CheckConstraint(
            "status IN ('active', 'inactive')",
            name="ck_catalog_sources_status",
        ),
        Index(
            "uq_catalog_sources_authoritative",
            "project_id",
            unique=True,
            postgresql_where=text("is_authoritative"),
        ),
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_catalog_sources_project",
            ondelete="RESTRICT",
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    kind: Mapped[str] = mapped_column(String(20), nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="inactive")
    is_authoritative: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    mapping: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False, default=dict)
    revision: Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class CatalogImport(Base):
    __tablename__ = "catalog_imports"
    __table_args__ = (
        UniqueConstraint("project_id", "id", name="uq_catalog_imports_project_id"),
        CheckConstraint(
            "status IN ('draft', 'uploading', 'ready', 'pending', 'processing', "
            "'completed', 'completed_with_errors', 'failed', 'cancel_requested', "
            "'cancelled', 'validated')",
            name="ck_catalog_imports_status",
        ),
        CheckConstraint(
            "total_rows >= 0 AND processed_rows >= 0 AND error_count >= 0",
            name="ck_catalog_imports_counts",
        ),
        CheckConstraint("mode IN ('patch', 'snapshot')", name="ck_catalog_imports_mode"),
        CheckConstraint("revision > 0", name="ck_catalog_imports_revision"),
        CheckConstraint("jsonb_typeof(manifest) = 'array'", name="ck_catalog_imports_manifest"),
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_catalog_imports_project",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "source_id"],
            ["catalog_sources.project_id", "catalog_sources.id"],
            name="fk_catalog_imports_source_project",
            ondelete="RESTRICT",
        ),
        Index("ix_catalog_imports_source", "project_id", "source_id"),
        Index("ix_catalog_imports_status", "project_id", "status"),
        Index("ix_catalog_imports_created_at", "project_id", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    source_id: Mapped[str] = mapped_column(String(36), nullable=False)
    status: Mapped[str] = mapped_column(String(30), nullable=False, default="pending")
    # Existing direct callers are full snapshots; future public DTO defaults to patch.
    mode: Mapped[str] = mapped_column(String(16), default="snapshot", server_default="snapshot")
    revision: Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    manifest: Mapped[list[dict[str, object]]] = mapped_column(
        JSONB,
        default=list,
        server_default=text("'[]'::jsonb"),
    )
    mapping_snapshot: Mapped[dict[str, object]] = mapped_column(
        JSONB,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    statistics: Mapped[dict[str, object]] = mapped_column(
        JSONB,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    source_as_of: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    confirm_empty_snapshot: Mapped[bool] = mapped_column(
        Boolean,
        default=False,
        server_default=text("false"),
    )
    total_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    processed_rows: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    error_count: Mapped[int] = mapped_column(Integer, nullable=False, default=0)
    source_read_complete: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    structural_error: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    deactivation_safe: Mapped[bool] = mapped_column(Boolean, nullable=False, default=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class CatalogImportError(Base):
    __tablename__ = "catalog_import_errors"
    __table_args__ = (
        UniqueConstraint(
            "project_id",
            "import_id",
            "row_number",
            name="uq_catalog_import_errors_import_row",
        ),
        CheckConstraint("row_number > 0", name="ck_catalog_import_errors_row_number"),
        CheckConstraint(
            "category IN ('completeness-critical', 'non-critical')",
            name="ck_catalog_import_errors_category",
        ),
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_catalog_import_errors_project",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "import_id"],
            ["catalog_imports.project_id", "catalog_imports.id"],
            name="fk_catalog_import_errors_import_project",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["project_id", "import_id", "upload_id"],
            [
                "catalog_upload_sessions.project_id",
                "catalog_upload_sessions.import_id",
                "catalog_upload_sessions.id",
            ],
            name="fk_catalog_errors_upload",
            ondelete="RESTRICT",
        ),
        Index("ix_catalog_import_errors_import", "project_id", "import_id"),
        Index("ix_catalog_import_errors_created_at", "created_at"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    import_id: Mapped[str] = mapped_column(String(36), nullable=False)
    row_number: Mapped[int] = mapped_column(Integer, nullable=False)
    error_code: Mapped[str] = mapped_column(String(100), nullable=False)
    error_message: Mapped[str] = mapped_column(PrivacyRedactedText(), nullable=False)
    category: Mapped[str] = mapped_column(String(30), nullable=False)
    safe_fragment: Mapped[str | None] = mapped_column(PrivacyRedactedText())
    upload_id: Mapped[str | None] = mapped_column(String(36))
    sheet_name: Mapped[str | None] = mapped_column(String(255))
    source_row_number: Mapped[int | None] = mapped_column(Integer)
    field_name: Mapped[str | None] = mapped_column(String(100))
    details: Mapped[list[dict[str, object]]] = mapped_column(
        PrivacyRedactedJSONB(),
        default=list,
        server_default=text("'[]'::jsonb"),
    )
    blocks_snapshot: Mapped[bool] = mapped_column(
        Boolean,
        Computed("category = 'completeness-critical'", persisted=True),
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


class Product(Base):
    __tablename__ = "products"
    __table_args__ = (
        UniqueConstraint("project_id", "id", name="uq_products_project_id"),
        UniqueConstraint(
            "project_id",
            "source_id",
            "external_id",
            name="uq_products_source_external",
        ),
        CheckConstraint(
            "status IN ('active', 'inactive')",
            name="ck_products_status",
        ),
        CheckConstraint("stock >= 0 AND stock < 'Infinity'::numeric", name="ck_products_stock"),
        CheckConstraint("price >= 0 AND price < 'Infinity'::numeric", name="ck_products_price"),
        CheckConstraint(
            "old_price >= 0 AND old_price < 'Infinity'::numeric",
            name="ck_products_old_price",
        ),
        CheckConstraint("jsonb_typeof(images) = 'array'", name="ck_products_images"),
        CheckConstraint(
            "min_order_quantity > 0 AND min_order_quantity < 'Infinity'::numeric",
            name="ck_products_min_order",
        ),
        CheckConstraint(
            "package_multiple > 0 AND package_multiple < 'Infinity'::numeric",
            name="ck_products_package_multiple",
        ),
        CheckConstraint("parent_product_id <> id", name="ck_products_parent_not_self"),
        ForeignKeyConstraint(
            ["project_id", "parent_product_id"],
            ["products.project_id", "products.id"],
            name="fk_products_parent_project",
            ondelete="NO ACTION",
            deferrable=True,
            initially="IMMEDIATE",
        ),
        ForeignKeyConstraint(
            ["project_id", "price_import_id"],
            ["catalog_imports.project_id", "catalog_imports.id"],
            name="fk_products_price_import",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "stock_import_id"],
            ["catalog_imports.project_id", "catalog_imports.id"],
            name="fk_products_stock_import",
            ondelete="RESTRICT",
        ),
        CheckConstraint("version > 0", name="ck_products_version"),
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_products_project",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "source_id"],
            ["catalog_sources.project_id", "catalog_sources.id"],
            name="fk_products_source_project",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "last_seen_import_id"],
            ["catalog_imports.project_id", "catalog_imports.id"],
            name="fk_products_last_import_project",
            ondelete="RESTRICT",
        ),
        Index("ix_products_sku", "project_id", "sku"),
        Index(
            "ix_products_scope_sku_lower",
            "project_id",
            "source_id",
            text("lower(sku)"),
            postgresql_where=text("status = 'active'"),
        ),
        Index("ix_products_scope_cursor", "project_id", "source_id", "id"),
        Index("ix_products_category", "project_id", "category"),
        Index("ix_products_activity", "project_id", "status"),
        Index("ix_products_parent", "project_id", "parent_product_id"),
        Index("ix_products_currency_price", "project_id", "currency", "price"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    source_id: Mapped[str] = mapped_column(String(36), nullable=False)
    external_id: Mapped[str] = mapped_column(String(255), nullable=False)
    sku: Mapped[str | None] = mapped_column(String(255))
    name: Mapped[str] = mapped_column(String(500), nullable=False)
    description: Mapped[str | None] = mapped_column(Text)
    brand: Mapped[str | None] = mapped_column(String(255))
    url: Mapped[str | None] = mapped_column(Text)
    images: Mapped[list[str]] = mapped_column(
        JSONB,
        default=list,
        server_default=text("'[]'::jsonb"),
    )
    parent_product_id: Mapped[str | None] = mapped_column(String(36))
    min_order_quantity: Mapped[Decimal | None] = mapped_column(Numeric(18, 4))
    package_multiple: Mapped[Decimal | None] = mapped_column(Numeric(18, 4))
    unit: Mapped[str | None] = mapped_column(String(32))
    category: Mapped[str | None] = mapped_column(String(255))
    attributes: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False, default=dict)
    price: Mapped[Decimal | None] = mapped_column(Numeric(18, 4))
    old_price: Mapped[Decimal | None] = mapped_column(Numeric(18, 4))
    stock: Mapped[Decimal | None] = mapped_column(Numeric(18, 4))
    in_stock: Mapped[bool | None] = mapped_column(Boolean)
    price_confirmed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    stock_confirmed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    price_source_as_of: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    stock_source_as_of: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    price_valid_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    stock_valid_until: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    price_import_id: Mapped[str | None] = mapped_column(String(36))
    stock_import_id: Mapped[str | None] = mapped_column(String(36))
    search_text_hash: Mapped[str | None] = mapped_column(String(64))
    currency: Mapped[str | None] = mapped_column(String(3))
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="active")
    last_seen_import_id: Mapped[str | None] = mapped_column(String(36))
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class Customer(Base):
    __tablename__ = "customers"
    __table_args__ = (
        UniqueConstraint("project_id", "id", name="uq_customers_project_id"),
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_customers_project",
            ondelete="RESTRICT",
        ),
        Index("ix_customers_project", "project_id"),
        CheckConstraint("revision >= 1", name="ck_customers_revision"),
        ForeignKeyConstraint(
            ["project_id", "active_collection_id", "id"],
            [
                "customer_contact_collections.project_id",
                "customer_contact_collections.id",
                "customer_contact_collections.customer_id",
            ],
            name="fk_customers_active_collection",
            ondelete="RESTRICT",
            use_alter=True,
        ),
        Index("ix_customers_project_created", "project_id", "created_at", "id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    profile: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False, default=dict)
    consent_status: Mapped[str] = mapped_column(String(30), nullable=False, default="pending")
    consent_version: Mapped[str | None] = mapped_column(String(100))
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1, server_default="1")
    active_collection_id: Mapped[str | None] = mapped_column(String(36))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class CustomerIdentity(Base):
    __tablename__ = "customer_identities"
    __table_args__ = (
        UniqueConstraint("project_id", "id", name="uq_customer_identities_project_id"),
        UniqueConstraint("project_id", "id", "customer_id", name="uq_customer_identities_card"),
        UniqueConstraint(
            "project_id",
            "channel_type",
            "external_user_id",
            name="uq_customer_identities_external",
        ),
        CheckConstraint(
            "verification_status IN ('unverified', 'verified')",
            name="ck_customer_identities_verification_status",
        ),
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_customer_identities_project",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "customer_id"],
            ["customers.project_id", "customers.id"],
            name="fk_customer_identities_customer_project",
            ondelete="CASCADE",
        ),
        Index("ix_customer_identities_customer", "project_id", "customer_id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    customer_id: Mapped[str] = mapped_column(String(36), nullable=False)
    channel_type: Mapped[str] = mapped_column(String(50), nullable=False)
    external_user_id: Mapped[str] = mapped_column(String(255), nullable=False)
    contact_value: Mapped[str | None] = mapped_column(String(255))
    verification_status: Mapped[str] = mapped_column(
        String(20), nullable=False, default="unverified"
    )
    verified_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    verification_source: Mapped[str | None] = mapped_column(String(100))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class CustomerConsentVersion(Base):
    __tablename__ = "customer_consent_versions"
    __table_args__ = (
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            ondelete="RESTRICT",
            name="fk_customer_consent_versions_project",
        ),
    )

    project_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    version: Mapped[str] = mapped_column(String(100), primary_key=True)
    text: Mapped[str] = mapped_column(Text, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class CustomerContactCollection(Base):
    __tablename__ = "customer_contact_collections"
    __table_args__ = (
        UniqueConstraint("project_id", "id", name="uq_customer_collections_project_id"),
        UniqueConstraint("project_id", "id", "customer_id", name="uq_customer_collections_card"),
        UniqueConstraint(
            "project_id", "consent_action_ref", name="uq_customer_collections_consent_action"
        ),
        Index(
            "uq_customer_collections_pending_card",
            "project_id",
            "customer_id",
            unique=True,
            postgresql_where=text("status IN ('pending', 'collecting')"),
        ),
        Index(
            "uq_customer_collections_pending_identity",
            "project_id",
            "identity_id",
            unique=True,
            postgresql_where=text("status IN ('pending', 'collecting')"),
        ),
        ForeignKeyConstraint(
            ["project_id", "customer_id"],
            ["customers.project_id", "customers.id"],
            ondelete="RESTRICT",
            name="fk_customer_collections_customer",
        ),
        ForeignKeyConstraint(
            ["project_id", "identity_id", "customer_id"],
            [
                "customer_identities.project_id",
                "customer_identities.id",
                "customer_identities.customer_id",
            ],
            ondelete="RESTRICT",
            name="fk_customer_collections_identity",
        ),
        ForeignKeyConstraint(
            ["project_id", "session_id", "channel_id"],
            ["dialog_sessions.project_id", "dialog_sessions.id", "dialog_sessions.channel_id"],
            ondelete="RESTRICT",
            name="fk_customer_collections_dialog",
        ),
        ForeignKeyConstraint(
            ["project_id", "consent_version"],
            ["customer_consent_versions.project_id", "customer_consent_versions.version"],
            ondelete="RESTRICT",
            name="fk_customer_collections_consent",
        ),
        CheckConstraint("revision >= 1", name="ck_customer_collections_revision"),
        CheckConstraint("schema_revision >= 1", name="ck_customer_collections_schema_revision"),
        CheckConstraint("dialog_generation >= 0", name="ck_customer_collections_generation"),
        CheckConstraint(
            "status IN ('pending', 'collecting', 'completed', 'skipped')",
            name="ck_customer_collections_status",
        ),
        CheckConstraint(
            "next_field IS NULL OR next_field IN ('name', 'phone', 'email', 'consent')",
            name="ck_customer_collections_next_field",
        ),
        CheckConstraint(
            "jsonb_typeof(accepted_values) = 'object'",
            name="ck_customer_collections_values_object",
        ),
        CheckConstraint(
            "((status = 'completed' AND next_field IS NULL "
            "AND accepted_values = '{}'::jsonb AND completed_at IS NOT NULL "
            "AND consent_accepted_at IS NOT NULL AND consent_action_ref IS NOT NULL) "
            "OR (status IN ('pending', 'collecting') AND next_field IS NOT NULL "
            "AND completed_at IS NULL AND consent_accepted_at IS NULL "
            "AND consent_action_ref IS NULL)) AND skipped_at IS NULL "
            "OR (status = 'skipped' AND next_field IS NULL AND accepted_values = '{}'::jsonb "
            "AND skipped_at IS NOT NULL AND completed_at IS NULL "
            "AND consent_accepted_at IS NULL AND consent_action_ref IS NULL)",
            name="ck_customer_collections_completion_proof",
        ),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid4()))
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    customer_id: Mapped[str] = mapped_column(String(36), nullable=False)
    identity_id: Mapped[str] = mapped_column(String(36), nullable=False)
    channel_id: Mapped[str] = mapped_column(String(100), nullable=False)
    session_id: Mapped[str] = mapped_column(String(100), nullable=False)
    dialog_generation: Mapped[int] = mapped_column(Integer, nullable=False)
    schema_version: Mapped[str] = mapped_column(String(30), nullable=False, default="contacts-v1")
    schema_revision: Mapped[int] = mapped_column(Integer, nullable=False)
    consent_version: Mapped[str] = mapped_column(String(100), nullable=False)
    phone_default_region: Mapped[str | None] = mapped_column(String(2))
    consent_accepted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    consent_action_ref: Mapped[str | None] = mapped_column(String(200))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending")
    skipped_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    next_field: Mapped[str | None] = mapped_column(String(20), default="name")
    accepted_values: Mapped[dict[str, object]] = mapped_column(JSONB, nullable=False, default=dict)
    revision: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    context_nonce: Mapped[str] = mapped_column(String(36), nullable=False)
    context_expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now(), onupdate=func.now()
    )


class KbDocument(Base):
    deleted_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    __tablename__ = "kb_documents"
    __table_args__ = (
        UniqueConstraint("project_id", "id", name="uq_kb_documents_project_id"),
        UniqueConstraint(
            "project_id",
            "source_key",
            "version",
            name="uq_kb_documents_source_version",
        ),
        CheckConstraint("version > 0", name="ck_kb_documents_version"),
        CheckConstraint(
            "status IN ('pending', 'processing', 'active', 'failed', 'archived')",
            name="ck_kb_documents_status",
        ),
        CheckConstraint("format IN ('pdf', 'docx', 'txt')", name="ck_kb_documents_format"),
        CheckConstraint("size_bytes >= 0", name="ck_kb_documents_size_nonnegative"),
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_kb_documents_project",
            ondelete="RESTRICT",
        ),
        Index("ix_kb_documents_processing_status", "project_id", "status"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    source_key: Mapped[str] = mapped_column(String(500), nullable=False)
    filename: Mapped[str] = mapped_column(String(500), nullable=False)
    format: Mapped[str | None] = mapped_column(String(10))
    size_bytes: Mapped[int | None] = mapped_column(BigInteger)
    checksum_sha256: Mapped[str | None] = mapped_column(String(64))
    storage_key: Mapped[str | None] = mapped_column(String(1000))
    error_code: Mapped[str | None] = mapped_column(String(100))
    operation_id: Mapped[str | None] = mapped_column(String(36))
    source_metadata: Mapped[dict[str, Any]] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    title: Mapped[str | None] = mapped_column(String(500))
    content: Mapped[str | None] = mapped_column(Text)
    version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    status: Mapped[str] = mapped_column(String(20), nullable=False, default="pending")
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        nullable=False,
        server_default=func.now(),
        onupdate=func.now(),
    )


class KbChunk(Base):
    __tablename__ = "kb_chunks"
    __table_args__ = (
        Index(
            "uq_kb_chunks_legacy_document_index",
            "project_id",
            "document_id",
            "chunk_index",
            unique=True,
            postgresql_where=text("generation_id IS NULL"),
        ),
        Index(
            "uq_kb_chunks_generation_index",
            "project_id",
            "document_id",
            "generation_id",
            "chunk_index",
            unique=True,
            postgresql_where=text("generation_id IS NOT NULL"),
        ),
        CheckConstraint("chunk_index >= 0", name="ck_kb_chunks_index"),
        CheckConstraint(
            "content_hash IS NULL OR content_hash ~ '^[0-9a-f]{64}$'",
            name="ck_kb_chunks_content_hash",
        ),
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_kb_chunks_project",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "document_id"],
            ["kb_documents.project_id", "kb_documents.id"],
            name="fk_kb_chunks_document_project",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["project_id", "generation_id"],
            ["knowledge_generations.project_id", "knowledge_generations.id"],
            name="fk_kb_chunks_generation_project",
            ondelete="RESTRICT",
        ),
        Index("ix_kb_chunks_document", "project_id", "document_id"),
        Index("ix_kb_chunks_generation", "project_id", "generation_id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    document_id: Mapped[str] = mapped_column(String(36), nullable=False)
    chunk_index: Mapped[int] = mapped_column(Integer, nullable=False)
    content: Mapped[str] = mapped_column(Text, nullable=False)
    content_hash: Mapped[str | None] = mapped_column(String(64))
    source_metadata: Mapped[dict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    vector_id: Mapped[str | None] = mapped_column(String(255))
    generation_id: Mapped[str | None] = mapped_column(String(36))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )


class KnowledgeGeneration(Base):
    manifest: Mapped[dict | None] = mapped_column(JSONB(none_as_null=True))
    maximum_cost: Mapped[Decimal | None] = mapped_column(Numeric(24, 8))
    cost_reservations: Mapped[dict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    search_checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    search_integrity_status: Mapped[str] = mapped_column(
        String(20), default="unknown", server_default="unknown"
    )
    search_integrity_error: Mapped[str | None] = mapped_column(String(100))
    __tablename__ = "knowledge_generations"
    __table_args__ = (
        CheckConstraint(
            "maximum_cost IS NULL OR maximum_cost >= 0", name="ck_knowledge_generation_budget"
        ),
        UniqueConstraint(
            "project_id",
            "id",
            name="uq_knowledge_generations_project_id",
        ),
        CheckConstraint(
            "model_version >= 1",
            name="ck_knowledge_generations_model_version_positive",
        ),
        CheckConstraint(
            "dimension IS NULL OR dimension > 0",
            name="ck_knowledge_generations_dimension_positive",
        ),
        CheckConstraint(
            "status IN ('building', 'active', 'failed', 'retired', 'cancelled')",
            name="ck_knowledge_generations_status",
        ),
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_knowledge_generations_project",
            ondelete="RESTRICT",
        ),
        Index("ix_knowledge_generations_project_status", "project_id", "status"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    model_id: Mapped[str] = mapped_column(String(255), nullable=False)
    model_version: Mapped[int] = mapped_column(Integer, nullable=False)
    dimension: Mapped[int | None] = mapped_column(Integer)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    total_chunks: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    indexed_chunks: Mapped[int] = mapped_column(
        Integer, nullable=False, default=0, server_default=text("0")
    )
    cancel_requested: Mapped[bool] = mapped_column(
        Boolean, nullable=False, default=False, server_default=text("false")
    )
    error_code: Mapped[str | None] = mapped_column(String(100))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class KnowledgeEmbeddingCache(Base):
    """Project-scoped paid results in an explicitly compatible embedding space."""

    __tablename__ = "knowledge_embedding_cache"
    __table_args__ = (
        UniqueConstraint("project_id", "cache_key", name="uq_knowledge_embedding_cache_key"),
        ForeignKeyConstraint(["project_id"], ["projects.id"], ondelete="RESTRICT"),
        ForeignKeyConstraint(
            ["model_id", "model_version"],
            ["llm_models.model_id", "llm_models.version"],
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "status IN ('pending', 'calling', 'ready', 'invalid')",
            name="ck_knowledge_embedding_status",
        ),
        CheckConstraint(
            "dimension > 0 AND model_version > 0 AND text_preparation_version > 0",
            name="ck_knowledge_embedding_identity",
        ),
        CheckConstraint(
            "(status = 'ready') = (vector IS NOT NULL)", name="ck_knowledge_embedding_result"
        ),
        CheckConstraint("content_hash ~ '^[0-9a-f]{64}$'", name="ck_knowledge_embedding_hash"),
        Index("ix_knowledge_embedding_operation", "project_id", "operation_id"),
    )

    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    cache_key: Mapped[str] = mapped_column(String(64), nullable=False)
    content_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    model_id: Mapped[str] = mapped_column(String(255), nullable=False)
    model_version: Mapped[int] = mapped_column(Integer, nullable=False)
    dimension: Mapped[int] = mapped_column(Integer, nullable=False)
    text_preparation_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    operation_id: Mapped[str] = mapped_column(String(200), nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False)
    vector: Mapped[list[float] | None] = mapped_column(JSONB(none_as_null=True))


class KnowledgeDocumentDeletion(Base):
    """Durable logical tombstone and the private, retryable erasure plan."""

    __tablename__ = "knowledge_document_deletions"
    __table_args__ = (
        UniqueConstraint("project_id", "source_key", name="uq_knowledge_document_deletion_source"),
        UniqueConstraint("operation_id", name="uq_knowledge_document_deletion_operation"),
        ForeignKeyConstraint(["project_id"], ["projects.id"], ondelete="RESTRICT"),
        CheckConstraint(
            "status IN ('pending', 'completed')", name="ck_knowledge_document_deletion_status"
        ),
        CheckConstraint(
            "(status = 'completed') = (completed_at IS NOT NULL)",
            name="ck_knowledge_document_deletion_completed",
        ),
        Index("ix_knowledge_document_deletion_project", "project_id", "status"),
    )
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=_new_id)
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    source_key: Mapped[str] = mapped_column(String(255), nullable=False)
    operation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    manifest: Mapped[dict] = mapped_column(JSONB, nullable=False)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="pending")
    error_code: Mapped[str | None] = mapped_column(String(100))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class KnowledgeEmbeddingCacheSource(Base):
    """Retain shared paid vectors only while an undeleted source still owns them."""

    __tablename__ = "knowledge_embedding_cache_sources"
    __table_args__ = (
        ForeignKeyConstraint(
            ["project_id", "cache_key"],
            ["knowledge_embedding_cache.project_id", "knowledge_embedding_cache.cache_key"],
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["project_id", "document_id"],
            ["kb_documents.project_id", "kb_documents.id"],
            ondelete="CASCADE",
        ),
        Index("ix_knowledge_cache_source_document", "project_id", "document_id"),
    )
    project_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    cache_key: Mapped[str] = mapped_column(String(64), primary_key=True)
    document_id: Mapped[str] = mapped_column(String(36), primary_key=True)


class ProjectKnowledgeSettings(Base):
    __tablename__ = "project_knowledge_settings"
    __table_args__ = (
        CheckConstraint(
            "(embedding_model_id IS NULL) = (embedding_model_version IS NULL)",
            name="ck_project_embedding_model_pair",
        ),
        CheckConstraint(
            "embedding_model_version IS NULL OR embedding_model_version > 0",
            name="ck_project_embedding_model_version",
        ),
        CheckConstraint(
            "revision >= 1",
            name="ck_project_knowledge_settings_revision_positive",
        ),
        CheckConstraint(
            "rag_mode IN ('always', 'auto', 'on_demand')",
            name="ck_project_knowledge_settings_rag_mode",
        ),
        CheckConstraint(
            "search_type IN ('vector', 'keyword', 'hybrid')",
            name="ck_project_knowledge_settings_search_type",
        ),
        CheckConstraint(
            "relevance_threshold >= 0 AND relevance_threshold <= 1",
            name="ck_project_knowledge_settings_relevance_threshold",
        ),
        CheckConstraint(
            "max_chunks > 0 AND max_chunks <= 5", name="ck_project_knowledge_settings_max_chunks"
        ),
        CheckConstraint(
            "max_chunk_chars > 0 AND max_chunk_chars <= 1200",
            name="ck_project_knowledge_settings_max_chunk_chars",
        ),
        CheckConstraint(
            "token_budget > 0 AND token_budget <= 4000",
            name="ck_project_knowledge_settings_token_budget",
        ),
        ForeignKeyConstraint(
            ["project_id"],
            ["projects.id"],
            name="fk_project_knowledge_settings_project",
            ondelete="CASCADE",
        ),
        ForeignKeyConstraint(
            ["project_id", "active_generation_id"],
            ["knowledge_generations.project_id", "knowledge_generations.id"],
            name="fk_project_knowledge_settings_active_generation",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["embedding_model_id", "embedding_model_version"],
            ["llm_models.model_id", "llm_models.version"],
            name="fk_project_knowledge_settings_embedding_model",
            ondelete="RESTRICT",
        ),
    )

    project_id: Mapped[str] = mapped_column(
        String(36),
        primary_key=True,
        nullable=False,
    )
    revision: Mapped[int] = mapped_column(Integer, primary_key=True, nullable=False)
    embedding_model_id: Mapped[str | None] = mapped_column(String(255))
    embedding_model_version: Mapped[int | None] = mapped_column(Integer)
    rag_mode: Mapped[str] = mapped_column(
        String(20), nullable=False, default="auto", server_default="auto"
    )
    search_type: Mapped[str] = mapped_column(
        String(20), nullable=False, default="vector", server_default="vector"
    )
    relevance_threshold: Mapped[float] = mapped_column(
        Float, nullable=False, default=0.7, server_default="0.7"
    )
    max_chunks: Mapped[int] = mapped_column(Integer, nullable=False, default=5, server_default="5")
    max_chunk_chars: Mapped[int] = mapped_column(
        Integer, nullable=False, default=1200, server_default="1200"
    )
    token_budget: Mapped[int] = mapped_column(
        Integer, nullable=False, default=4000, server_default="4000"
    )
    active_generation_id: Mapped[str | None] = mapped_column(String(36))
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), nullable=False, server_default=func.now()
    )
    created_by: Mapped[str | None] = mapped_column(String(36))
