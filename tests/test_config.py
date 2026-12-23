import pytest
from pydantic import SecretStr, ValidationError

from ai_seller_core.core.config import Settings
from ai_seller_core.scenarios.config import ResponseSettings

DATABASE_URL = "postgresql+asyncpg://user:password@localhost:5432/ai_seller"
PRODUCTION_FIELDS = {
    "secret_encryption_key": "secret-key",
    "jwt_private_key": "private-key",
    "jwt_active_kid": "issuer-2026",
    "auth_exchange_server_credential": "s" * 32,
    "jwt_public_keys": {
        "issuer-2026": "-----BEGIN PUBLIC KEY-----\nkey-data\n-----END PUBLIC KEY-----"
    },
}


def make_settings(**overrides: object) -> Settings:
    return Settings(_env_file=None, database_url=DATABASE_URL, **overrides)


def test_llm_protocol_settings_are_explicit_environment_options(monkeypatch):
    monkeypatch.setenv("LLM_TOOL_PROTOCOL", "functions")
    monkeypatch.setenv("LLM_STRUCTURED_OUTPUT_FORMAT", "json_schema_inline")
    monkeypatch.setenv("LLM_TOKEN_COUNTER_PROTOCOL", "tokens_count")
    settings = make_settings(**PRODUCTION_FIELDS, llm_base_url="https://any-provider.example/v1")
    assert settings.llm_tool_protocol == "functions"
    assert settings.llm_structured_output_format == "json_schema_inline"
    assert settings.llm_token_counter_protocol == "tokens_count"


@pytest.mark.parametrize(
    "field",
    [
        "llm_tool_protocol",
        "llm_structured_output_format",
        "llm_token_counter_protocol",
    ],
)
def test_llm_protocol_settings_reject_unknown_values(field):
    with pytest.raises(ValidationError):
        make_settings(**{field: "auto"})


def test_response_settings_defaults_operator_handoff_policy() -> None:
    settings = ResponseSettings()

    assert settings.operator_accept_timeout_seconds == 30
    assert settings.operator_search_window_minutes == 5
    assert settings.after_missed_action == "resume_on_unmatched"


def test_response_settings_accepts_per_agent_operator_timings() -> None:
    settings = ResponseSettings(
        operator_accept_timeout_seconds=45,
        operator_search_window_minutes=8,
        after_missed_action="resume_on_unmatched",
    )

    assert settings.operator_accept_timeout_seconds == 45
    assert settings.operator_search_window_minutes == 8
    assert settings.after_missed_action == "resume_on_unmatched"


@pytest.mark.parametrize(
    "values",
    [
        {"operator_accept_timeout_seconds": 0},
        {"operator_accept_timeout_seconds": -1},
        {"operator_search_window_minutes": 0},
        {"operator_search_window_minutes": -1},
        {"after_missed_action": "resume"},
    ],
)
def test_response_settings_rejects_invalid_handoff_policy(values: dict[str, object]) -> None:
    with pytest.raises(ValidationError):
        ResponseSettings.model_validate(values)


def test_development_profile_allows_local_settings_without_external_secrets() -> None:
    settings = make_settings(app_env="development")

    assert settings.secret_encryption_key is None


def test_jwt_settings_match_the_mvp_contract() -> None:
    settings = make_settings(**PRODUCTION_FIELDS)

    assert settings.jwt_access_token_ttl_minutes == 15
    assert settings.jwt_issuer == "ai-manager-api"
    assert settings.jwt_audience == "ai-manager-api"
    assert settings.jwt_public_keys == PRODUCTION_FIELDS["jwt_public_keys"]
    assert settings.jwt_standalone_enabled is False


def test_auth_exchange_credential_must_be_at_least_32_characters() -> None:
    with pytest.raises(ValidationError, match="AUTH_EXCHANGE_SERVER_CREDENTIAL"):
        make_settings(auth_exchange_server_credential="too-short")


def test_jwt_signing_key_and_kid_must_be_configured_together() -> None:
    with pytest.raises(ValidationError, match="JWT_PRIVATE_KEY and JWT_ACTIVE_KID"):
        make_settings(jwt_private_key="private-key")


@pytest.mark.parametrize("ttl_minutes", [0, 16])
def test_jwt_access_token_ttl_must_be_between_one_and_fifteen_minutes(
    ttl_minutes: int,
) -> None:
    with pytest.raises(ValidationError):
        make_settings(jwt_access_token_ttl_minutes=ttl_minutes)


def test_jwt_public_keys_load_from_json_environment(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    public_keys_json = (
        '{"issuer-2026":"-----BEGIN PUBLIC KEY-----\\nkey-data\\n-----END PUBLIC KEY-----"}'
    )
    monkeypatch.setenv("JWT_PUBLIC_KEYS", public_keys_json)

    settings = make_settings(
        **{name: value for name, value in PRODUCTION_FIELDS.items() if name != "jwt_public_keys"}
    )

    assert settings.jwt_public_keys == {
        "issuer-2026": "-----BEGIN PUBLIC KEY-----\nkey-data\n-----END PUBLIC KEY-----"
    }


@pytest.mark.parametrize(
    "jwt_public_keys",
    [
        {"": "public-key"},
        {"issuer-2026": ""},
        {"issuer-2026": "-----BEGIN PRIVATE KEY-----\nprivate-data"},
    ],
)
def test_jwt_public_keys_reject_empty_ids_values_and_private_keys(
    jwt_public_keys: dict[str, str],
) -> None:
    with pytest.raises(ValidationError):
        make_settings(jwt_public_keys=jwt_public_keys)


@pytest.mark.parametrize("app_env", ["staging", "production"])
def test_deployment_profiles_require_jwt_public_keys(app_env: str) -> None:
    with pytest.raises(ValidationError, match="JWT_PUBLIC_KEYS"):
        make_settings(
            app_env=app_env,
            search_index_url="https://search_index.example.com",
            secret_encryption_key="secret-key",
        )


def test_standalone_mode_requires_a_secret_and_is_limited_to_local_profiles() -> None:
    with pytest.raises(ValidationError, match="JWT_STANDALONE_SECRET"):
        make_settings(app_env="development", jwt_standalone_enabled=True)

    for app_env in ("development", "local"):
        settings = make_settings(
            app_env=app_env,
            jwt_standalone_enabled=True,
            jwt_standalone_secret="standalone-secret",
        )
        assert settings.jwt_standalone_enabled is True
        assert isinstance(settings.jwt_standalone_secret, SecretStr)

    for app_env in ("test", "staging", "production"):
        with pytest.raises(ValidationError, match="only allowed in development/local"):
            make_settings(
                app_env=app_env,
                jwt_standalone_enabled=True,
                jwt_standalone_secret="standalone-secret",
            )


def test_standalone_secret_cannot_be_configured_when_mode_is_disabled() -> None:
    with pytest.raises(ValidationError, match="JWT_STANDALONE_ENABLED"):
        make_settings(jwt_standalone_secret="standalone-secret")


@pytest.mark.parametrize(
    ("overrides", "missing_setting"),
    [
        (
            {"app_env": "production", "secret_encryption_key": "test-key"},
            "JWT_PUBLIC_KEYS",
        ),
        (
            {"app_env": "staging", "search_index_url": "https://search_index.example.com"},
            "SECRET_ENCRYPTION_KEY",
        ),
    ],
)
def test_deployment_profiles_require_auth_and_encryption_settings(
    overrides: dict[str, object],
    missing_setting: str,
) -> None:
    with pytest.raises(ValidationError, match=missing_setting):
        make_settings(**overrides)


def test_production_profile_accepts_required_configuration(monkeypatch) -> None:
    monkeypatch.delenv("APP_ENV", raising=False)
    settings = make_settings(**PRODUCTION_FIELDS)

    assert settings.app_env == "production"
    assert isinstance(settings.database_url, SecretStr)
    assert isinstance(settings.secret_encryption_key, SecretStr)
    assert str(settings.database_url) == "**********"


def test_database_url_is_required(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("DATABASE_URL", raising=False)

    with pytest.raises(ValidationError, match="database_url"):
        Settings(_env_file=None)


@pytest.mark.parametrize(
    "database_url",
    [
        "",
        "postgresql+asyncpg://user:CHANGE_ME@localhost:5432/ai_seller",
        "postgresql://user:password@localhost:5432/ai_seller",
        "not-a-url",
    ],
)
def test_database_url_rejects_empty_placeholder_or_unsupported_urls(
    database_url: str,
) -> None:
    with pytest.raises(ValidationError):
        Settings(_env_file=None, database_url=database_url)


def test_invalid_profile_is_rejected() -> None:
    with pytest.raises(ValidationError, match="app_env"):
        make_settings(app_env="prod")


def test_activity_retention_defaults_to_thirty_days() -> None:
    settings = make_settings(**PRODUCTION_FIELDS)

    assert settings.activity_retention_days == 30
    assert settings.project_deletion_retention_days == 30
