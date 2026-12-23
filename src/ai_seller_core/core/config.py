import re
from functools import lru_cache
from typing import Literal

from pydantic import AliasChoices, AnyHttpUrl, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError


class Settings(BaseSettings):
    app_name: str = "AI Seller Core"
    app_env: Literal["local", "development", "test", "staging", "production"] = "production"
    log_level: Literal["DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"] = "INFO"
    log_format: Literal["json", "text"] = "json"
    jwt_access_token_ttl_minutes: int = Field(default=15, ge=1, le=15)
    jwt_issuer: Literal["ai-manager-api"] = "ai-manager-api"
    jwt_audience: Literal["ai-manager-api"] = "ai-manager-api"
    jwt_public_keys: dict[str, str] = Field(default_factory=dict)
    jwt_private_key: SecretStr | None = None
    jwt_active_kid: str | None = None
    jwt_standalone_enabled: bool = False
    jwt_standalone_secret: SecretStr | None = None
    auth_exchange_server_credential: SecretStr | None = None
    platform_admin_api_key: SecretStr | None = None
    database_url: SecretStr
    meilisearch_url: AnyHttpUrl | None = None
    meilisearch_api_key: SecretStr | None = None
    meilisearch_search_api_key: SecretStr | None = None
    meilisearch_index_products: str = Field(default="products", pattern=r"^[a-zA-Z0-9_-]+$")
    meilisearch_index_kb_chunks: str = Field(default="kb_chunks", pattern=r"^[a-zA-Z0-9_-]+$")
    meilisearch_connect_timeout_seconds: float = Field(default=3, gt=0, le=30)
    meilisearch_timeout_seconds: float = Field(default=5, gt=0, le=30)
    meilisearch_task_timeout_seconds: float = Field(default=60, gt=0, le=300)
    meilisearch_max_connections: int = Field(default=10, ge=1, le=100)
    meilisearch_max_keepalive_connections: int = Field(default=5, ge=0, le=100)
    meilisearch_filterable_product_attributes: list[str] = Field(default_factory=list)
    knowledge_hybrid_semantic_ratio: float = Field(default=0.5, gt=0, lt=1)
    llm_base_url: AnyHttpUrl | None = None
    llm_api_key: SecretStr | None = None
    llm_tool_protocol: Literal["tools", "functions"] = "tools"
    llm_structured_output_format: Literal["json_object", "json_schema", "json_schema_inline"] = (
        "json_object"
    )
    llm_token_counter_protocol: Literal["disabled", "tokens_count", "context_budget"] = "disabled"
    llm_auth_url: AnyHttpUrl | None = None
    llm_auth_scope: str | None = None
    llm_timeout_seconds: float = Field(default=30.0, gt=0, le=120)
    llm_max_output_tokens: int = Field(default=512, gt=0)
    secret_encryption_key: SecretStr | None = None
    api_host: str = "127.0.0.1"
    api_port: int = Field(default=8000, ge=1, le=65535)
    public_api_base_url: AnyHttpUrl | None = None
    job_poll_interval_seconds: float = 1.0
    job_lease_seconds: int = 60
    background_worker_concurrency: int = Field(default=2, ge=1, le=4)
    background_maintenance_interval_seconds: int = Field(default=600, ge=10, le=86400)
    project_deletion_retention_days: int | None = Field(default=30, ge=1)
    activity_retention_days: int | None = Field(default=30, ge=1)
    catalog_upload_storage_root: str = Field(
        default="/var/lib/ai_manager/uploads",
        validation_alias=AliasChoices(
            "UPLOAD_STORAGE_ROOT", "CATALOG_UPLOAD_STORAGE_ROOT", "catalog_upload_storage_root"
        ),
    )
    knowledge_parse_memory_bytes: int = Field(
        default=512 * 1024**2, ge=128 * 1024**2, le=2 * 1024**3
    )
    catalog_upload_part_bytes: int = Field(default=8 * 1024**2, ge=64 * 1024, le=8 * 1024**2)
    catalog_upload_file_bytes: int = Field(default=64 * 1024**2, ge=1)
    catalog_upload_import_bytes: int = Field(default=256 * 1024**2, ge=1)
    catalog_upload_project_bytes: int = Field(default=1024**3, ge=1)
    catalog_upload_account_bytes: int = Field(default=4 * 1024**3, ge=1)
    catalog_upload_ttl_seconds: int = Field(default=86400, ge=60)
    catalog_upload_max_files: int = Field(default=32, ge=1, le=100)
    catalog_upload_rows: int = Field(default=500000, ge=1)
    catalog_upload_xlsx_unpacked_bytes: int = Field(default=512 * 1024**2, ge=1)
    catalog_upload_timeout_seconds: int = Field(default=120, ge=1, le=600)
    catalog_parse_batch_rows: int = Field(default=500, ge=1, le=1000)
    catalog_parse_batch_bytes: int = Field(default=1024**2, ge=1024, le=8 * 1024**2)
    catalog_parse_timeout_seconds: int = Field(default=300, ge=1, le=3600)
    catalog_import_starts_per_hour: int = Field(default=5, ge=1, le=100)
    catalog_report_timeout_seconds: int = Field(default=120, ge=1, le=600)

    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        env_ignore_empty=True,
        extra="ignore",
    )

    @field_validator("log_level", mode="before")
    @classmethod
    def normalize_log_level(cls, value: object) -> object:
        return value.upper() if isinstance(value, str) else value

    @field_validator("log_format", mode="before")
    @classmethod
    def normalize_log_format(cls, value: object) -> object:
        return value.lower() if isinstance(value, str) else value

    @field_validator("database_url")
    @classmethod
    def validate_database_url(cls, value: SecretStr) -> SecretStr:
        raw_value = value.get_secret_value().strip()
        if not raw_value:
            raise ValueError("DATABASE_URL must not be empty")
        if _is_placeholder(raw_value):
            raise ValueError("DATABASE_URL must not contain a placeholder")

        try:
            url = make_url(raw_value)
        except ArgumentError:
            raise ValueError("DATABASE_URL must be a valid PostgreSQL URL") from None
        if url.drivername != "postgresql+asyncpg":
            raise ValueError("DATABASE_URL must use the postgresql+asyncpg driver")
        return value

    @field_validator(
        "llm_api_key",
        "meilisearch_api_key",
        "meilisearch_search_api_key",
        "secret_encryption_key",
        "jwt_standalone_secret",
        "platform_admin_api_key",
    )
    @classmethod
    def validate_optional_secrets(cls, value: SecretStr | None) -> SecretStr | None:
        if value is None:
            return None
        raw_value = value.get_secret_value().strip()
        if not raw_value:
            raise ValueError("Configured secrets must not be empty")
        if _is_placeholder(raw_value):
            raise ValueError("Configured secrets must not contain placeholders")
        return value

    @model_validator(mode="after")
    def validate_meilisearch(self) -> "Settings":
        if (self.meilisearch_url is None) != (self.meilisearch_api_key is None):
            raise ValueError("MEILISEARCH_URL and MEILISEARCH_API_KEY must be configured together")
        if self.meilisearch_search_api_key is not None and self.meilisearch_url is None:
            raise ValueError("MEILISEARCH_SEARCH_API_KEY requires MEILISEARCH_URL")
        if self.meilisearch_url is not None and self.meilisearch_search_api_key is None:
            raise ValueError("A separate MEILISEARCH_SEARCH_API_KEY is required")
        if self.meilisearch_max_keepalive_connections > self.meilisearch_max_connections:
            raise ValueError("Meilisearch keepalive limit exceeds connection limit")
        attributes = self.meilisearch_filterable_product_attributes
        if (
            len(attributes) > 32
            or len(set(attributes)) != len(attributes)
            or any(not re.fullmatch(r"[A-Za-z][A-Za-z0-9_]{0,63}", a) for a in attributes)
        ):
            raise ValueError("Invalid platform allowlist of product filter attributes")
        if self.meilisearch_index_products == self.meilisearch_index_kb_chunks:
            raise ValueError("Product and knowledge indexes must be distinct")
        if self.meilisearch_url is not None:
            url = self.meilisearch_url
            if url.username or url.password or url.query or url.fragment or url.path != "/":
                raise ValueError("Meilisearch URL must be an origin without credentials")
            if url.scheme != "https" and url.host not in {"127.0.0.1", "localhost", "[::1]"}:
                raise ValueError("Remote Meilisearch connections must use HTTPS")
        return self

    @field_validator("platform_admin_api_key")
    @classmethod
    def validate_platform_admin_api_key(cls, value: SecretStr | None) -> SecretStr | None:
        if value is not None and len(value.get_secret_value()) < 32:
            raise ValueError("Platform admin API key must be at least 32 characters long")
        return value

    @field_validator("jwt_public_keys")
    @classmethod
    def validate_jwt_public_keys(cls, value: dict[str, str]) -> dict[str, str]:
        for key_id, public_key in value.items():
            if not key_id.strip():
                raise ValueError("JWT public key IDs must not be empty")
            if not public_key.strip():
                raise ValueError("JWT public keys must not be empty")
            if "PRIVATE KEY" in public_key.upper():
                raise ValueError("JWT_PUBLIC_KEYS must contain public keys only")
        return value

    @field_validator("jwt_active_kid")
    @classmethod
    def validate_jwt_active_kid(cls, value: str | None) -> str | None:
        if value is not None and not value.strip():
            raise ValueError("JWT_ACTIVE_KID must not be empty")
        return value

    @field_validator("public_api_base_url")
    @classmethod
    def validate_public_api_base_url(cls, value: AnyHttpUrl | None) -> AnyHttpUrl | None:
        if value is None:
            return None
        if value.scheme != "https":
            raise ValueError("PUBLIC_API_BASE_URL must use HTTPS")
        if value.port not in (None, 443):
            raise ValueError("PUBLIC_API_BASE_URL must use port 443")
        if value.username is not None or value.password is not None:
            raise ValueError("PUBLIC_API_BASE_URL must not contain credentials")
        if value.query is not None or value.fragment is not None:
            raise ValueError("PUBLIC_API_BASE_URL must not contain query or fragment")
        return value

    @field_validator("llm_base_url", "llm_auth_url")
    @classmethod
    def validate_llm_urls(cls, value: AnyHttpUrl | None) -> AnyHttpUrl | None:
        if value is None:
            return None
        if value.scheme != "https":
            raise ValueError("LLM URLs must use HTTPS")
        if value.username is not None or value.password is not None:
            raise ValueError("LLM URLs must not contain credentials")
        if value.query is not None or value.fragment is not None:
            raise ValueError("LLM URLs must not contain query or fragment")
        return value

    @field_validator("llm_auth_scope")
    @classmethod
    def validate_llm_auth_scope(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = value.strip()
        if not value:
            raise ValueError("LLM_AUTH_SCOPE must not be empty")
        if _is_placeholder(value):
            raise ValueError("LLM_AUTH_SCOPE must not contain a placeholder")
        return value

    @field_validator("auth_exchange_server_credential")
    @classmethod
    def validate_auth_exchange_server_credential(cls, value: SecretStr | None) -> SecretStr | None:
        if value is not None and len(value.get_secret_value()) < 32:
            raise ValueError("AUTH_EXCHANGE_SERVER_CREDENTIAL must be at least 32 characters")
        return value

    @model_validator(mode="after")
    def validate_deployment_profile(self) -> "Settings":
        if (self.llm_auth_url is None) != (self.llm_auth_scope is None):
            raise ValueError("LLM_AUTH_URL and LLM_AUTH_SCOPE must be configured together")

        if (self.jwt_private_key is None) != (self.jwt_active_kid is None):
            raise ValueError("JWT_PRIVATE_KEY and JWT_ACTIVE_KID must be configured together")

        if self.jwt_standalone_enabled:
            if self.app_env not in {"local", "development"}:
                raise ValueError("JWT standalone mode is only allowed in development/local")
            if self.jwt_standalone_secret is None:
                raise ValueError(
                    "JWT_STANDALONE_SECRET is required when standalone mode is enabled"
                )
        elif self.jwt_standalone_secret is not None:
            raise ValueError("JWT_STANDALONE_SECRET requires JWT_STANDALONE_ENABLED")

        if self.app_env in {"staging", "production"}:
            if self.secret_encryption_key is None:
                raise ValueError(
                    f"SECRET_ENCRYPTION_KEY is required for the {self.app_env} profile"
                )
            if not self.jwt_public_keys:
                raise ValueError(f"JWT_PUBLIC_KEYS is required for the {self.app_env} profile")
            if self.jwt_private_key is None or self.jwt_active_kid is None:
                raise ValueError(
                    "JWT_PRIVATE_KEY and JWT_ACTIVE_KID are required for the "
                    f"{self.app_env} profile"
                )
            if self.auth_exchange_server_credential is None:
                raise ValueError(
                    f"AUTH_EXCHANGE_SERVER_CREDENTIAL is required for the {self.app_env} profile"
                )
        return self


@lru_cache
def get_settings() -> Settings:
    return Settings()


def _is_placeholder(value: str) -> bool:
    normalized = value.casefold()
    return any(
        marker in normalized
        for marker in (
            "change-me",
            "change_me",
            "changeme",
            "your-password",
            "your_password",
            "placeholder",
        )
    )
