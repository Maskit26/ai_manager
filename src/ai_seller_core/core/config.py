from functools import lru_cache
from typing import Literal

from pydantic import AnyHttpUrl, Field, SecretStr, field_validator, model_validator
from pydantic_settings import BaseSettings, SettingsConfigDict
from sqlalchemy.engine import make_url
from sqlalchemy.exc import ArgumentError


class Settings(BaseSettings):
    app_name: str = "AI Seller Core"
    app_env: Literal["local", "development", "test", "staging", "production"] = "development"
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
    qdrant_url: AnyHttpUrl | None = None
    qdrant_api_key: SecretStr | None = None
    qdrant_collection_name: str = Field(default="ai_seller_vectors", min_length=1)
    beget_base_url: AnyHttpUrl = Field(
        default="https://api-llm.beget.com/v1/",
        validate_default=True,
    )
    beget_api_key: SecretStr | None = None
    beget_model_id: str | None = None
    beget_embedding_model_id: str | None = None
    beget_timeout_seconds: float = Field(default=30.0, gt=0, le=120)
    llm_base_url: AnyHttpUrl | None = None
    llm_api_key: SecretStr | None = None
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
    project_deletion_retention_days: int | None = Field(default=None, ge=1)
    activity_retention_days: int | None = Field(default=None, ge=1)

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
        "qdrant_api_key",
        "beget_api_key",
        "llm_api_key",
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

    @field_validator("beget_base_url")
    @classmethod
    def validate_beget_base_url(cls, value: AnyHttpUrl) -> AnyHttpUrl:
        if value.scheme != "https":
            raise ValueError("BEGET_BASE_URL must use HTTPS")
        if value.port not in (None, 443):
            raise ValueError("BEGET_BASE_URL must use port 443")
        if value.username is not None or value.password is not None:
            raise ValueError("BEGET_BASE_URL must not contain credentials")
        if value.query is not None or value.fragment is not None:
            raise ValueError("BEGET_BASE_URL must not contain query or fragment")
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

    @field_validator("beget_model_id", "beget_embedding_model_id")
    @classmethod
    def validate_beget_model_id(cls, value: str | None) -> str | None:
        if value is None:
            return None
        value = value.strip()
        if not value:
            raise ValueError("BEGET_MODEL_ID must not be empty")
        if _is_placeholder(value):
            raise ValueError("BEGET_MODEL_ID must not contain a placeholder")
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
            if self.qdrant_url is None:
                raise ValueError(f"QDRANT_URL is required for the {self.app_env} profile")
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
