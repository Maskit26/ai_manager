"""Typed public responses; private storage identifiers are deliberately absent."""

from datetime import datetime
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from ai_seller_core.prices.schemas import FileManifest


class ReadDTO(BaseModel):
    model_config = ConfigDict(extra="forbid")


class FreshnessRead(ReadDTO):
    state: Literal["unknown", "source_current", "expired"]
    confirmed_at: datetime | None
    source_as_of: datetime | None
    source_valid_until: datetime | None
    expires_at: datetime | None
    import_id: str | None


class ProductRead(ReadDTO):
    id: str
    external_id: str
    sku: str | None
    name: str
    description: str | None
    brand: str | None
    category: str | None
    attributes: dict
    price: str | None
    old_price: str | None
    stock: str | None
    currency: str | None
    in_stock: bool | None
    images: list[str]
    url: str | None
    parent_product_id: str | None
    min_order_quantity: str | None
    unit: str | None
    package_multiple: str | None
    status: str
    version: int
    source_id: str
    last_seen_import_id: str | None
    freshness: dict[str, FreshnessRead]
    authoritative_fields: list[str]
    variants: list[dict[str, str | None]]


class ProductListRead(ReadDTO):
    items: list[ProductRead]
    next_cursor: str | None


class ProductSearchRead(ReadDTO):
    products: list[ProductRead]
    outcome: Literal["found", "not_found", "ambiguous", "unavailable"]
    authoritative_fields: list[str]
    as_of: datetime
    generation_id: str | None
    error_code: str | None


class ProductKeywordSearchRead(ProductSearchRead):
    next_cursor: str | None


class SourceRead(ReadDTO):
    id: UUID | None
    kind: str | None
    status: str | None
    is_authoritative: bool
    mapping: dict
    revision: int


class CatalogSettingsRead(ReadDTO):
    revision: int
    price_ttl_seconds: int | None
    stock_ttl_seconds: int | None
    catalog_revision: int
    active_generation_id: UUID | None
    filterable_attributes: list[str]


class CompletenessRead(ReadDTO):
    source_read_complete: bool
    structural_error: bool
    deactivation_safe: bool
    reasons: list[str] = []


class IndexingRead(ReadDTO):
    status: str
    generation_id: UUID | None
    operation_id: UUID | None = None
    catalog_revision: int | None = None
    error_code: str | None = None


class ImportRead(ReadDTO):
    id: UUID
    revision: int
    mode: str
    source_id: UUID
    status: str
    stage: str
    manifest: list[FileManifest]
    mapping: dict
    progress: dict[str, int]
    statistics: dict[str, int]
    error_code: str | None
    finalization_error: str | None = None
    error_count: int = 0
    completeness: CompletenessRead
    indexing: IndexingRead
    created_at: datetime
    completed_at: datetime | None
    validation_status: str | None = None
    finalization_ready: bool = False
    validation_run: str | None = None
    validation_started_at: datetime | None = None
    validated_at: datetime | None = None
    files: list[dict] = []


class ImportListRead(ReadDTO):
    items: list[ImportRead]
    next_cursor: UUID | None


class UploadRead(ReadDTO):
    upload_id: UUID
    import_id: UUID | None
    purpose: str
    error_code: str | None = None
    file_key: str
    filename: str
    format: str
    content_type: str
    expected_size: int
    received_size: int
    part_size: int
    total_parts: int
    received_parts: int
    accepted_parts: list[int]
    missing_parts: list[int]
    revision: int
    status: str
    expires_at: datetime


class PartRead(ReadDTO):
    part_number: int
    sha256: str
    size_bytes: int
    revision: int


class OperationRead(ReadDTO):
    operation_id: UUID


class SheetPreviewRead(ReadDTO):
    name: str
    headers: list[str]
    sample_rows: list[list[str]]


class FilePreviewRead(ReadDTO):
    file_key: str
    filename: str
    format: str
    sheets: list[SheetPreviewRead]


class PreviewRead(ReadDTO):
    ready: bool
    status: str
    files: list[FilePreviewRead]
    error_code: str | None


class LimitsRead(ReadDTO):
    file_bytes: int
    import_bytes: int
    project_bytes: int
    account_bytes: int
    storage_reservation_factor: int
    part_bytes: int
    max_files: int
    rows: int
    upload_ttl_seconds: int
    xlsx_unpacked_bytes: int
    import_starts_per_hour: int = 5


class ImportErrorRead(ReadDTO):
    id: UUID
    row_number: int
    file_key: str | None
    filename: str | None
    sheet_name: str | None
    source_row_number: int | None
    field: str | None
    code: str
    message: str
    severity: str
    blocks_snapshot: bool
    details: list[dict]


class ImportErrorsRead(ReadDTO):
    items: list[ImportErrorRead]
    next_cursor: str | None
    validation_run: str | None
    complete: bool
