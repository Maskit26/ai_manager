"""Project-scoped catalog import, generation and indexing state."""

from datetime import datetime
from uuid import uuid4

from sqlalchemy import (
    BigInteger,
    Boolean,
    CheckConstraint,
    DateTime,
    ForeignKeyConstraint,
    Index,
    Integer,
    String,
    Text,
    UniqueConstraint,
    func,
    text,
)
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.orm import Mapped, mapped_column

from ai_seller_core.persistence.base import Base


class ProjectRow:
    id: Mapped[str] = mapped_column(String(36), primary_key=True, default=lambda: str(uuid4()))
    project_id: Mapped[str] = mapped_column(String(100), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        nullable=False,
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True),
        server_default=func.now(),
        onupdate=func.now(),
        nullable=False,
    )


def owned(table: str, *constraints):
    return (
        UniqueConstraint("project_id", "id", name=f"uq_{table}_project_id"),
        ForeignKeyConstraint(
            ["project_id"], ["projects.id"], name=f"fk_{table}_project", ondelete="RESTRICT"
        ),
        *constraints,
    )


class CatalogGeneration(ProjectRow, Base):
    __tablename__ = "catalog_generations"
    search_checked_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))
    search_integrity_status: Mapped[str] = mapped_column(
        String(20), default="unknown", server_default="unknown"
    )
    search_integrity_error: Mapped[str | None] = mapped_column(String(100))
    __table_args__ = owned(
        __tablename__,
        ForeignKeyConstraint(
            ["model_id", "model_version"],
            ["llm_models.model_id", "llm_models.version"],
            name="fk_catalog_generations_model",
            ondelete="RESTRICT",
        ),
        CheckConstraint("model_version > 0", name="ck_catalog_generations_model_version"),
        CheckConstraint(
            "(model_id IS NULL) = (model_version IS NULL)",
            name="ck_catalog_generations_model_pair",
        ),
        CheckConstraint(
            "model_id IS NOT NULL OR (dimension IS NULL AND embedding_space IS NULL)",
            name="ck_catalog_generations_keyword_space",
        ),
        CheckConstraint(
            "dimension IS NULL OR dimension > 0", name="ck_catalog_generations_dimension"
        ),
        CheckConstraint(
            "status IN ('building','active','retired','failed','cancelled')",
            name="ck_catalog_generations_status",
        ),
        CheckConstraint(
            "target_revision > 0 AND total_products >= 0 AND indexed_products >= 0 "
            "AND indexed_products <= total_products",
            name="ck_catalog_generations_counts",
        ),
        CheckConstraint(
            "status <> 'active' OR (indexed_products = total_products AND "
            "(model_id IS NULL OR (dimension IS NOT NULL AND embedding_space IS NOT NULL)))",
            name="ck_catalog_generations_active_dimension",
        ),
        Index(
            "uq_catalog_generations_active",
            "project_id",
            unique=True,
            postgresql_where=text("status = 'active'"),
        ),
        Index("ix_catalog_generations_status", "project_id", "status"),
    )
    model_id: Mapped[str | None] = mapped_column(String(255))
    model_version: Mapped[int | None] = mapped_column(Integer)
    dimension: Mapped[int | None] = mapped_column(Integer)
    embedding_space: Mapped[str | None] = mapped_column(String(100))
    text_preparation_version: Mapped[int] = mapped_column(Integer, server_default="1", default=1)
    target_revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    executor_job_id: Mapped[str | None] = mapped_column(String(36))
    status: Mapped[str] = mapped_column(String(20), server_default="building", default="building")
    total_products: Mapped[int] = mapped_column(BigInteger, server_default="0", default=0)
    indexed_products: Mapped[int] = mapped_column(BigInteger, server_default="0", default=0)
    cancel_requested: Mapped[bool] = mapped_column(
        Boolean, server_default=text("false"), default=False
    )
    error_code: Mapped[str | None] = mapped_column(String(100))
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class CatalogSettings(ProjectRow, Base):
    __tablename__ = "catalog_settings"
    __table_args__ = owned(
        __tablename__,
        UniqueConstraint("project_id", name="uq_catalog_settings_project"),
        ForeignKeyConstraint(
            ["project_id", "source_id"],
            ["catalog_sources.project_id", "catalog_sources.id"],
            name="fk_catalog_settings_source",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["project_id", "active_generation_id"],
            ["catalog_generations.project_id", "catalog_generations.id"],
            name="fk_catalog_settings_active_generation",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "revision > 0 AND catalog_revision > 0 AND source_revision > 0",
            name="ck_catalog_settings_revisions",
        ),
        CheckConstraint(
            "price_ttl_seconds IS NULL OR price_ttl_seconds > 0",
            name="ck_catalog_settings_price_ttl",
        ),
        CheckConstraint(
            "stock_ttl_seconds IS NULL OR stock_ttl_seconds > 0",
            name="ck_catalog_settings_stock_ttl",
        ),
    )
    revision: Mapped[int] = mapped_column(Integer, server_default="1", default=1)
    source_id: Mapped[str | None] = mapped_column(String(36))
    source_revision: Mapped[int] = mapped_column(Integer, server_default="1", default=1)
    catalog_revision: Mapped[int] = mapped_column(BigInteger, server_default="1", default=1)
    active_generation_id: Mapped[str | None] = mapped_column(String(36))
    price_ttl_seconds: Mapped[int | None] = mapped_column(Integer)
    stock_ttl_seconds: Mapped[int | None] = mapped_column(Integer)


class CatalogSearchRateLimit(Base):
    """One bounded keyword-search counter per authenticated user/project."""

    __tablename__ = "catalog_search_rate_limits"
    __table_args__ = (
        ForeignKeyConstraint(["project_id"], ["projects.id"], ondelete="RESTRICT"),
        ForeignKeyConstraint(["user_id"], ["users.id"], ondelete="CASCADE"),
        CheckConstraint("request_count BETWEEN 1 AND 60", name="ck_catalog_search_rate_count"),
    )
    project_id: Mapped[str] = mapped_column(String(100), primary_key=True)
    user_id: Mapped[str] = mapped_column(Text, primary_key=True)
    window_started_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    request_count: Mapped[int] = mapped_column(Integer, nullable=False)


class CatalogUploadSession(ProjectRow, Base):
    __tablename__ = "catalog_upload_sessions"
    __table_args__ = owned(
        __tablename__,
        UniqueConstraint("project_id", "import_id", "id", name="uq_catalog_upload_import_id"),
        UniqueConstraint("project_id", "import_id", "file_key", name="uq_catalog_upload_file"),
        ForeignKeyConstraint(
            ["project_id", "import_id"],
            ["catalog_imports.project_id", "catalog_imports.id"],
            name="fk_catalog_upload_import",
            ondelete="RESTRICT",
        ),
        CheckConstraint("length(format) > 0", name="ck_catalog_upload_format"),
        CheckConstraint(
            "(purpose = 'catalog') = (import_id IS NOT NULL)", name="ck_upload_purpose_import"
        ),
        CheckConstraint(
            "status IN ('uploading','assembled','verifying','ready','failed',"
            "'expired','cancelled')",
            name="ck_catalog_upload_status",
        ),
        CheckConstraint(
            "expected_size > 0 "
            "AND received_size >= 0 AND received_size <= expected_size "
            "AND part_size > 0 AND total_parts > 0 "
            "AND received_parts >= 0 AND received_parts <= total_parts "
            "AND revision > 0",
            name="ck_catalog_upload_counts",
        ),
        CheckConstraint("sha256 ~ '^[0-9a-f]{64}$'", name="ck_catalog_upload_sha256"),
        CheckConstraint("expires_at > created_at", name="ck_catalog_upload_expiry"),
        Index("ix_catalog_upload_expiry", "status", "expires_at"),
    )
    import_id: Mapped[str | None] = mapped_column(String(36))
    purpose: Mapped[str] = mapped_column(
        String(30), nullable=False, default="catalog", server_default="catalog"
    )
    metadata_json: Mapped[dict] = mapped_column(
        JSONB, nullable=False, default=dict, server_default=text("'{}'::jsonb")
    )
    file_key: Mapped[str] = mapped_column(String(100), nullable=False)
    filename: Mapped[str] = mapped_column(String(255), nullable=False)
    format: Mapped[str] = mapped_column(String(10), nullable=False)
    content_type: Mapped[str] = mapped_column(String(150), nullable=False)
    expected_size: Mapped[int] = mapped_column(BigInteger, nullable=False)
    received_size: Mapped[int] = mapped_column(BigInteger, default=0, server_default="0")
    sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    part_size: Mapped[int] = mapped_column(Integer, default=8388608, server_default="8388608")
    total_parts: Mapped[int] = mapped_column(Integer, nullable=False)
    received_parts: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    status: Mapped[str] = mapped_column(String(20), default="uploading", server_default="uploading")
    revision: Mapped[int] = mapped_column(Integer, default=1, server_default="1")
    storage_key: Mapped[str | None] = mapped_column(String(255))
    expires_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class CatalogUploadPart(ProjectRow, Base):
    __tablename__ = "catalog_upload_parts"
    __table_args__ = owned(
        __tablename__,
        UniqueConstraint("project_id", "upload_id", "part_number", name="uq_catalog_upload_part"),
        ForeignKeyConstraint(
            ["project_id", "upload_id"],
            ["catalog_upload_sessions.project_id", "catalog_upload_sessions.id"],
            name="fk_catalog_part_upload",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "part_number > 0 AND size_bytes > 0 AND byte_offset >= 0", name="ck_catalog_part_bounds"
        ),
        CheckConstraint("sha256 ~ '^[0-9a-f]{64}$'", name="ck_catalog_part_sha256"),
    )
    upload_id: Mapped[str] = mapped_column(String(36), nullable=False)
    part_number: Mapped[int] = mapped_column(Integer, nullable=False)
    size_bytes: Mapped[int] = mapped_column(Integer, nullable=False)
    byte_offset: Mapped[int] = mapped_column(BigInteger, nullable=False)
    sha256: Mapped[str] = mapped_column(String(64), nullable=False)
    storage_key: Mapped[str] = mapped_column(String(255), nullable=False)


class CatalogImportStaging(ProjectRow, Base):
    __tablename__ = "catalog_import_staging"
    __table_args__ = owned(
        __tablename__,
        UniqueConstraint("project_id", "import_id", "row_number", name="uq_catalog_staging_row"),
        ForeignKeyConstraint(
            ["project_id", "import_id", "upload_id"],
            [
                "catalog_upload_sessions.project_id",
                "catalog_upload_sessions.import_id",
                "catalog_upload_sessions.id",
            ],
            name="fk_catalog_staging_upload_import",
            ondelete="RESTRICT",
        ),
        CheckConstraint("row_number > 0 AND source_row_number > 0", name="ck_catalog_staging_row"),
        CheckConstraint(
            "status IN ('pending','valid','rejected','duplicate')", name="ck_catalog_staging_status"
        ),
        CheckConstraint(
            "jsonb_typeof(normalized) = 'object'", name="ck_catalog_staging_normalized"
        ),
        Index("ix_catalog_staging_status", "project_id", "import_id", "status"),
        Index("ix_catalog_staging_external", "project_id", "import_id", "external_id"),
        Index(
            "ix_catalog_staging_parent",
            "project_id",
            "import_id",
            text("(normalized ->> 'parent_external_id')"),
        ),
    )
    import_id: Mapped[str] = mapped_column(String(36), nullable=False)
    upload_id: Mapped[str] = mapped_column(String(36), nullable=False)
    row_number: Mapped[int] = mapped_column(BigInteger, nullable=False)
    source_row_number: Mapped[int] = mapped_column(BigInteger, nullable=False)
    sheet_name: Mapped[str] = mapped_column(String(255), default="", server_default="")
    external_id: Mapped[str | None] = mapped_column(String(255))
    normalized: Mapped[dict[str, object]] = mapped_column(
        JSONB,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    present_fields: Mapped[list[str]] = mapped_column(
        JSONB,
        default=list,
        server_default=text("'[]'::jsonb"),
    )
    status: Mapped[str] = mapped_column(String(20), default="pending", server_default="pending")


class CatalogIndexOperation(ProjectRow, Base):
    __tablename__ = "catalog_index_operations"
    __table_args__ = owned(
        __tablename__,
        UniqueConstraint(
            "project_id", "generation_id", "operation_key", name="uq_catalog_index_operation"
        ),
        ForeignKeyConstraint(
            ["project_id", "generation_id"],
            ["catalog_generations.project_id", "catalog_generations.id"],
            name="fk_catalog_operation_generation",
            ondelete="RESTRICT",
        ),
        CheckConstraint("kind IN ('upsert','delete','cleanup')", name="ck_catalog_operation_kind"),
        CheckConstraint(
            "status IN ('pending','submitting','enqueued','processing','succeeded',"
            "'failed','ambiguous')",
            name="ck_catalog_operation_status",
        ),
        CheckConstraint("task_uid IS NULL OR task_uid >= 0", name="ck_catalog_operation_task"),
        CheckConstraint(
            "attempts >= 0 AND source_revision > 0", name="ck_catalog_operation_counts"
        ),
        CheckConstraint("request_hash ~ '^[0-9a-f]{64}$'", name="ck_catalog_operation_hash"),
        CheckConstraint(
            "length(operation_key) > 0 AND index_name ~ '^[a-zA-Z0-9_-]+$'",
            name="ck_catalog_operation_identity",
        ),
        CheckConstraint(
            "status NOT IN ('enqueued','processing','succeeded') OR task_uid IS NOT NULL",
            name="ck_catalog_operation_receipt",
        ),
        Index("ix_catalog_operations_pending", "project_id", "status", "available_at"),
    )
    generation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    operation_key: Mapped[str] = mapped_column(String(200), nullable=False)
    kind: Mapped[str] = mapped_column(String(16), nullable=False)
    source_revision: Mapped[int] = mapped_column(BigInteger, nullable=False)
    index_name: Mapped[str] = mapped_column(String(255), nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    payload: Mapped[dict[str, object]] = mapped_column(
        JSONB,
        default=dict,
        server_default=text("'{}'::jsonb"),
    )
    status: Mapped[str] = mapped_column(String(20), default="pending", server_default="pending")
    task_uid: Mapped[int | None] = mapped_column(BigInteger)
    attempts: Mapped[int] = mapped_column(Integer, default=0, server_default="0")
    error_code: Mapped[str | None] = mapped_column(String(100))
    available_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), server_default=func.now()
    )
    completed_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True))


class KnowledgeIndexOperation(ProjectRow, Base):
    """Durable receipt of a KB write; unknown submission blocks project purge."""

    __tablename__ = "knowledge_index_operations"
    __table_args__ = owned(
        __tablename__,
        UniqueConstraint("project_id", "operation_key", name="uq_knowledge_index_operation"),
        ForeignKeyConstraint(
            ["project_id", "generation_id"],
            ["knowledge_generations.project_id", "knowledge_generations.id"],
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "status IN ('submitting','enqueued','succeeded','failed','ambiguous')",
            name="ck_knowledge_index_operation_status",
        ),
        CheckConstraint("task_uid IS NULL OR task_uid >= 0", name="ck_knowledge_index_task"),
        CheckConstraint("request_hash ~ '^[0-9a-f]{64}$'", name="ck_knowledge_index_hash"),
        CheckConstraint(
            "status NOT IN ('enqueued','succeeded') OR task_uid IS NOT NULL",
            name="ck_knowledge_index_receipt",
        ),
        Index("ix_knowledge_index_project_status", "project_id", "status"),
    )
    generation_id: Mapped[str] = mapped_column(String(36), nullable=False)
    operation_key: Mapped[str] = mapped_column(String(200), nullable=False)
    index_name: Mapped[str] = mapped_column(String(255), nullable=False)
    request_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    status: Mapped[str] = mapped_column(String(20), nullable=False)
    task_uid: Mapped[int | None] = mapped_column(BigInteger)


class CatalogEmbeddingCache(ProjectRow, Base):
    """Durable paid-result cache; calling without a vector is never blindly retried."""

    __tablename__ = "catalog_embedding_cache"
    __table_args__ = owned(
        __tablename__,
        UniqueConstraint("project_id", "cache_key", name="uq_catalog_embedding_cache_key"),
        ForeignKeyConstraint(
            ["project_id", "product_id"],
            ["products.project_id", "products.id"],
            name="fk_catalog_embedding_product",
            ondelete="RESTRICT",
        ),
        ForeignKeyConstraint(
            ["model_id", "model_version"],
            ["llm_models.model_id", "llm_models.version"],
            name="fk_catalog_embedding_model",
            ondelete="RESTRICT",
        ),
        CheckConstraint(
            "status IN ('pending','calling','ready','invalid')", name="ck_catalog_embedding_status"
        ),
        CheckConstraint(
            "dimension > 0 AND model_version > 0 AND text_preparation_version > 0",
            name="ck_catalog_embedding_identity",
        ),
        CheckConstraint(
            "(status = 'ready') = (vector IS NOT NULL)",
            name="ck_catalog_embedding_result",
        ),
        Index("ix_catalog_embedding_operation", "project_id", "operation_id"),
    )
    product_id: Mapped[str] = mapped_column(String(36), nullable=False)
    cache_key: Mapped[str] = mapped_column(String(64), nullable=False)
    search_text_hash: Mapped[str] = mapped_column(String(64), nullable=False)
    model_id: Mapped[str] = mapped_column(String(255), nullable=False)
    model_version: Mapped[int] = mapped_column(Integer, nullable=False)
    dimension: Mapped[int] = mapped_column(Integer, nullable=False)
    text_preparation_version: Mapped[int] = mapped_column(Integer, nullable=False, default=1)
    status: Mapped[str] = mapped_column(String(16), nullable=False, default="pending")
    operation_id: Mapped[str | None] = mapped_column(String(200))
    vector: Mapped[list[float] | None] = mapped_column(JSONB(none_as_null=True))
