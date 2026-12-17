"""Typed public responses; private storage identifiers are deliberately absent."""

from datetime import datetime
from uuid import UUID

from pydantic import BaseModel, ConfigDict

from ai_seller_core.catalog.schemas import FileManifest


class ReadDTO(BaseModel):
    model_config = ConfigDict(extra="forbid")


class SourceRead(ReadDTO):
    id: UUID | None
    kind: str | None
    status: str | None
    is_authoritative: bool
    mapping: dict
    revision: int


class CompletenessRead(ReadDTO):
    source_read_complete: bool
    structural_error: bool
    deactivation_safe: bool


class IndexingRead(ReadDTO):
    status: str
    generation_id: UUID | None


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
    completeness: CompletenessRead
    indexing: IndexingRead
    created_at: datetime
    completed_at: datetime | None


class ImportListRead(ReadDTO):
    items: list[ImportRead]
    next_cursor: UUID | None


class UploadRead(ReadDTO):
    upload_id: UUID
    import_id: UUID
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
