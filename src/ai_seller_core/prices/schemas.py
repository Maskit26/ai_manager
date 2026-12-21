"""Strict transport contracts for catalog upload and source configuration."""

import re
import unicodedata
from datetime import datetime
from decimal import Decimal
from typing import Literal
from uuid import UUID

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator


class StrictDTO(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)


class FileManifest(StrictDTO):
    file_key: str = Field(min_length=1, max_length=100, pattern=r"^[a-zA-Z0-9_-]+$")
    filename: str = Field(min_length=1, max_length=255)
    format: Literal["csv", "xlsx"]
    size_bytes: int = Field(gt=0, description="Размер всего исходного файла в байтах.")
    sha256: str = Field(
        pattern=r"^[0-9a-f]{64}$",
        description="SHA-256 всего исходного файла: 64 строчные hex-цифры.",
    )

    @field_validator("filename")
    @classmethod
    def safe_filename(cls, value: str) -> str:
        if any(ord(c) < 32 or c in "/\\" for c in value) or value in {".", ".."}:
            raise ValueError("Invalid display filename")
        return value


class FileMapping(StrictDTO):
    file_key: str = Field(min_length=1, max_length=100, pattern=r"^[a-zA-Z0-9_-]+$")
    sheets: list[str] = Field(default_factory=list, max_length=100)
    header_row: int = Field(default=1, ge=1, le=1000)
    empty_values: Literal["retain", "clear"] = "retain"
    columns: dict[str, int] = Field(
        default_factory=dict,
        max_length=100,
        description="Поле товара → номер колонки с 1. Обязательны external_id и name.",
    )

    @field_validator("columns")
    @classmethod
    def known_columns(cls, value: dict[str, int]) -> dict[str, int]:
        allowed = {
            "external_id",
            "sku",
            "name",
            "description",
            "brand",
            "category",
            "url",
            "images",
            "parent_external_id",
            "min_order_quantity",
            "package_multiple",
            "unit",
            "price",
            "old_price",
            "currency",
            "stock",
            "in_stock",
            "price_valid_until",
            "stock_valid_until",
        }
        if any(
            (k not in allowed and not re.fullmatch(r"attributes\.[A-Za-z][A-Za-z0-9_]{0,63}", k))
            or not 1 <= v <= 100
            for k, v in value.items()
        ):
            raise ValueError("Unknown target field or invalid column number")
        if value and not {"external_id", "name"} <= value.keys():
            raise ValueError("Identity and name mappings are required")
        return value

    @field_validator("sheets")
    @classmethod
    def unique_sheets(cls, value: list[str]) -> list[str]:
        if len(set(value)) != len(value) or any(len(s) > 255 for s in value):
            raise ValueError("Invalid sheet selection")
        return value


class CatalogMapping(StrictDTO):
    schema_version: Literal[1] = 1
    encoding: Literal["utf-8", "utf-8-sig", "windows-1251"] = "utf-8-sig"
    delimiter: Literal[",", ";", "tab"] = ";"
    decimal_separator: Literal[".", ","] = "."
    group_separator: Literal["", " ", ".", ","] = ""
    default_currency: str | None = Field(default=None, pattern=r"^[A-Z]{3}$")
    files: list[FileMapping] = Field(default_factory=list, max_length=32)
    attributes: list[str] = Field(default_factory=list, max_length=32)

    @model_validator(mode="after")
    def unique_files(self):
        if len({f.file_key for f in self.files}) != len(self.files):
            raise ValueError("Duplicate mapping file key")
        if self.group_separator == self.decimal_separator:
            raise ValueError("Numeric separators must differ")
        if len(set(self.attributes)) != len(self.attributes) or any(
            not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", key) for key in self.attributes
        ):
            raise ValueError("Invalid declared attribute")
        if any(
            key.startswith("attributes.") and key[11:] not in self.attributes
            for file in self.files
            for key in file.columns
        ):
            raise ValueError("Attribute must be explicitly declared")
        return self


class SourceUpdate(StrictDTO):
    kind: Literal["csv", "xlsx"]
    mapping: CatalogMapping = Field(default_factory=CatalogMapping)


class CatalogSettingsUpdate(StrictDTO):
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "price_ttl_seconds": None,
                    "stock_ttl_seconds": 86400,
                }
            ]
        }
    )
    price_ttl_seconds: int | None = Field(
        default=None,
        ge=1,
        le=2147483647,
        description=(
            "Срок свежести цены в секундах. null отключает TTL, пропуск сохраняет значение."
        ),
    )
    stock_ttl_seconds: int | None = Field(
        default=None,
        ge=1,
        le=2147483647,
        description=(
            "Срок свежести остатка в секундах. null отключает TTL, пропуск сохраняет значение."
        ),
    )


class ImportCreate(StrictDTO):
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "mode": "patch",
                    "source_revision": 1,
                    "files": [
                        {
                            "file_key": "main",
                            "filename": "price.csv",
                            "format": "csv",
                            "size_bytes": 53,
                            "sha256": (
                                "8bef64799756ab134e7d8f4c1c9a617086b29b8f9c6852fa62d2ce47f131c6e0"
                            ),
                        }
                    ],
                }
            ]
        }
    )
    mode: Literal["patch", "snapshot"] = "patch"
    source_revision: int = Field(
        ge=1, description="Ревизия из GET /catalog/source, не revision импорта."
    )
    source_as_of: datetime | None = None
    files: list[FileManifest] = Field(min_length=1, max_length=100)

    @field_validator("source_as_of", mode="before")
    @classmethod
    def iso_timestamp(cls, value):
        if isinstance(value, str):
            value = datetime.fromisoformat(value.replace("Z", "+00:00"))
        if value is not None and (not isinstance(value, datetime) or value.tzinfo is None):
            raise ValueError("Timezone is required")
        return value

    @model_validator(mode="after")
    def unique_files(self):
        if len({f.file_key for f in self.files}) != len(self.files):
            raise ValueError("Duplicate manifest file key")
        return self


class UploadCreate(StrictDTO):
    file_key: str = Field(min_length=1, max_length=100)
    content_type: Literal[
        "text/csv", "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet"
    ]


class MappingUpdate(StrictDTO):
    source_revision: int = Field(ge=1)
    mapping: CatalogMapping


class EmptyCommand(StrictDTO):
    pass


class ImportStart(StrictDTO):
    confirm_empty_snapshot: bool = False


class ProductFilters(StrictDTO):
    category: str | None = Field(default=None, max_length=255)
    currency: str | None = Field(default=None, pattern=r"^[A-Z]{3}$")
    price_min: str | None = Field(default=None, pattern=r"^(0|[1-9][0-9]{0,13})(\.[0-9]{1,4})?$")
    price_max: str | None = Field(default=None, pattern=r"^(0|[1-9][0-9]{0,13})(\.[0-9]{1,4})?$")
    in_stock: bool | None = None
    attributes: dict[str, str] = Field(default_factory=dict, max_length=32)

    @model_validator(mode="after")
    def valid_filters(self):
        if (self.price_min is not None or self.price_max is not None) and not self.currency:
            raise ValueError("Currency is required with price bounds")
        if self.price_min is not None and self.price_max is not None:
            if Decimal(self.price_min) > Decimal(self.price_max):
                raise ValueError("Price bounds are reversed")
        if any(
            not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", key) or len(value) > 500
            for key, value in self.attributes.items()
        ):
            raise ValueError("Invalid attribute filter")
        return self


class ProductSearchRequest(StrictDTO):
    model_config = ConfigDict(
        json_schema_extra={
            "examples": [
                {
                    "query": "беспроводной пылесос",
                    "mode": "hybrid",
                    "filters": {"currency": "RUB", "price_max": "25000.00", "in_stock": True},
                    "top_k": 5,
                }
            ]
        }
    )
    query: str = Field(min_length=1, max_length=4000)
    mode: Literal["semantic", "hybrid"]
    filters: ProductFilters = Field(default_factory=ProductFilters)
    top_k: int = Field(default=5, ge=1, le=10)

    @field_validator("query")
    @classmethod
    def nonblank_query(cls, value):
        if not value.strip():
            raise ValueError("Query must not be blank")
        return value.strip()


class UploadRequest(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True)
    purpose: str = Field(default="file", pattern=r"^(file|catalog)$")
    import_id: str | None = None
    file_key: str | None = None
    filename: str | None = Field(default=None, max_length=255)
    content_type: str = Field(max_length=150)
    size_bytes: int | None = Field(default=None, gt=0)
    sha256: str | None = Field(default=None, pattern=r"^[0-9a-f]{64}$")

    @model_validator(mode="after")
    def consistent(self):
        if self.purpose == "catalog":
            if (
                not self.import_id
                or not self.file_key
                or any(value is not None for value in (self.filename, self.size_bytes, self.sha256))
            ):
                raise ValueError(
                    "Catalog upload requires import_id/file_key; bytes come from manifest"
                )
            self.import_id = str(UUID(self.import_id))
        elif (
            self.import_id
            or self.file_key
            or not all((self.filename, self.size_bytes, self.sha256))
        ):
            raise ValueError("Standalone upload requires filename, size_bytes, sha256")
        if self.filename and (
            self.filename in {".", ".."}
            or any(c in self.filename for c in "/\\:")
            or any(unicodedata.category(c).startswith("C") for c in self.filename)
        ):
            raise ValueError("Unsafe filename")
        return self
