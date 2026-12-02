from contextlib import asynccontextmanager
from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock
from uuid import UUID, uuid4

import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import HTTPException, Response
from fastapi.security import HTTPAuthorizationCredentials
from pydantic import SecretStr

from ai_seller_core.api.auth import create_access_token, verify_access_token
from ai_seller_core.api.v1 import token_auth
from ai_seller_core.core.config import Settings
from ai_seller_core.persistence.access_policy import AccountRole
from ai_seller_core.persistence.models import (
    RefreshTokenSession,
    UserIdentity,
)
from ai_seller_core.persistence.refresh_token_service import (
    RefreshRotation,
    RefreshRotationStatus,
    hash_refresh_token,
)

DATABASE_URL = "postgresql+asyncpg://test:test@localhost:5432/test"


class _Rows:
    def __init__(self, rows: list[tuple[str, str]]) -> None:
        self._rows = rows

    def all(self) -> list[tuple[str, str]]:
        return self._rows


class _Session:
    def __init__(self, *, identity: UserIdentity, memberships: list[tuple[str, str]]) -> None:
        self.identity = identity
        self.memberships = memberships
        self.add = Mock()
        self.flush = AsyncMock()
        self.scalar = AsyncMock(return_value=identity)
        self.execute = AsyncMock(return_value=_Rows(memberships))
        self.get = AsyncMock(return_value=identity)

    @asynccontextmanager
    async def begin(self):
        yield

    def in_transaction(self) -> bool:
        return True


@pytest.fixture
def key_pair() -> tuple[rsa.RSAPrivateKey, str, str]:
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    private_pem = private_key.private_bytes(
        encoding=serialization.Encoding.PEM,
        format=serialization.PrivateFormat.PKCS8,
        encryption_algorithm=serialization.NoEncryption(),
    ).decode("utf-8")
    public_pem = (
        private_key.public_key()
        .public_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        .decode("utf-8")
    )
    return private_key, private_pem, public_pem


def _settings(private_pem: str, public_pem: str) -> Settings:
    return Settings(
        _env_file=None,
        database_url=DATABASE_URL,
        jwt_private_key=private_pem,
        jwt_active_kid="test-key",
        jwt_public_keys={"test-key": public_pem},
        auth_exchange_server_credential="s" * 32,
    )


def _identity() -> UserIdentity:
    return UserIdentity(
        id="identity-id",
        user_id="backend-user-id",
        identity_provider="bitrix",
        external_user_id="145",
    )


@pytest.mark.anyio
async def test_authorization_returns_account_selection_without_issuing_tokens(
    monkeypatch: pytest.MonkeyPatch,
    key_pair: tuple[rsa.RSAPrivateKey, str, str],
) -> None:
    _, private_pem, public_pem = key_pair
    identity = _identity()
    account_one = str(uuid4())
    account_two = str(uuid4())
    session = _Session(
        identity=identity,
        memberships=[
            (account_one, "owner"),
            (account_two, "operator"),
        ],
    )
    monkeypatch.setattr(
        token_auth,
        "resolve_user_id",
        AsyncMock(return_value="backend-user-id"),
    )
    response = Response()

    result = await token_auth.authorize_bitrix_user(
        token_auth.AuthorizationRequest(external_user_id="145"),
        response,
        None,
        session,
        _settings(private_pem, public_pem),
    )

    assert isinstance(result, token_auth.AccountSelectionRequiredResponse)
    assert result.status == "account_selection_required"
    assert [option.account_id for option in result.accounts] == [account_one, account_two]
    assert "set-cookie" not in response.headers
    session.add.assert_not_called()


@pytest.mark.anyio
async def test_authorization_issues_access_token_and_secure_refresh_cookie(
    monkeypatch: pytest.MonkeyPatch,
    key_pair: tuple[rsa.RSAPrivateKey, str, str],
) -> None:
    _, private_pem, public_pem = key_pair
    identity = _identity()
    account_id = str(uuid4())
    session = _Session(identity=identity, memberships=[(account_id, "owner")])
    monkeypatch.setattr(
        token_auth,
        "resolve_user_id",
        AsyncMock(return_value="backend-user-id"),
    )
    response = Response()

    result = await token_auth.authorize_bitrix_user(
        token_auth.AuthorizationRequest(
            external_user_id="145",
            account_id=UUID(account_id),
        ),
        response,
        None,
        session,
        _settings(private_pem, public_pem),
    )

    assert isinstance(result, token_auth.TokenGrantResponse)
    assert result.account_id == account_id
    verified = verify_access_token(
        result.access_token,
        _settings(private_pem, public_pem),
    )
    assert verified.subject == "145"
    assert verified.scopes == frozenset(
        {
            "account:read",
            "projects:read",
            "projects:write",
            "members:read",
            "members:write",
            "agents:read",
            "agents:write",
            "dialogs:read",
            "dialogs:write",
            "billing:read",
            "billing:write",
        }
    )
    set_cookie = response.headers["set-cookie"]
    assert "HttpOnly" in set_cookie
    assert "Secure" in set_cookie
    assert "SameSite=lax" in set_cookie
    assert "Max-Age=2592000" in set_cookie
    stored_session = session.add.call_args.args[0]
    assert stored_session.token_hash == hash_refresh_token(
        set_cookie.split(";", maxsplit=1)[0].split("=", maxsplit=1)[1]
    )


@pytest.mark.anyio
async def test_refresh_rotates_cookie_and_reloads_current_role(
    monkeypatch: pytest.MonkeyPatch,
    key_pair: tuple[rsa.RSAPrivateKey, str, str],
) -> None:
    _, private_pem, public_pem = key_pair
    identity = _identity()
    refreshed_session = RefreshTokenSession(
        id="refresh-session-id",
        token_hash=hash_refresh_token("old-refresh"),
        family_id="family-id",
        identity_id=identity.id,
        user_id=identity.user_id,
        account_id=str(uuid4()),
        expires_at=datetime.now(UTC) + timedelta(days=30),
    )
    session = _Session(identity=identity, memberships=[])
    session.get = AsyncMock(return_value=identity)
    monkeypatch.setattr(
        token_auth,
        "rotate_refresh_token",
        AsyncMock(
            return_value=RefreshRotation(
                status=RefreshRotationStatus.ROTATED,
                session=refreshed_session,
                token="new-refresh",
            )
        ),
    )
    monkeypatch.setattr(
        token_auth,
        "get_active_membership_role",
        AsyncMock(return_value=AccountRole.OPERATOR),
    )
    response = Response()
    settings = _settings(private_pem, public_pem)

    result = await token_auth.refresh_access_token(
        response,
        session,
        settings,
        "old-refresh",
    )

    verified = verify_access_token(result.access_token, settings)
    assert verified.subject == "145"
    assert verified.account_id == refreshed_session.account_id
    assert verified.scopes == frozenset({"dialogs:read", "dialogs:write"})
    assert response.headers["set-cookie"].startswith("refresh_token=new-refresh;")


@pytest.mark.anyio
async def test_switch_account_revokes_old_family_and_issues_new_account_token(
    monkeypatch: pytest.MonkeyPatch,
    key_pair: tuple[rsa.RSAPrivateKey, str, str],
) -> None:
    _, private_pem, public_pem = key_pair
    identity = _identity()
    target_account_id = str(uuid4())
    current = RefreshTokenSession(
        id="refresh-session-id",
        token_hash=hash_refresh_token("old-refresh"),
        family_id="old-family",
        identity_id=identity.id,
        user_id=identity.user_id,
        account_id=str(uuid4()),
        expires_at=datetime.now(UTC) + timedelta(days=30),
    )
    session = _Session(identity=identity, memberships=[])
    session.scalar = AsyncMock(return_value=current)
    monkeypatch.setattr(
        token_auth,
        "get_active_membership_role",
        AsyncMock(return_value=AccountRole.ADMIN),
    )
    response = Response()
    settings = _settings(private_pem, public_pem)

    result = await token_auth.switch_account(
        token_auth.AccountSwitchRequest(account_id=UUID(target_account_id)),
        response,
        session,
        settings,
        "old-refresh",
    )

    verified = verify_access_token(result.access_token, settings)
    assert verified.account_id == target_account_id
    assert verified.scopes == frozenset(
        {
            "account:read",
            "projects:read",
            "projects:write",
            "members:read",
            "members:write",
            "agents:read",
            "agents:write",
            "dialogs:read",
            "dialogs:write",
            "billing:read",
            "billing:write",
        }
    )
    session.execute.assert_awaited_once()
    new_session = session.add.call_args.args[0]
    assert new_session.account_id == target_account_id
    assert new_session.family_id != current.family_id
    assert response.headers["set-cookie"].startswith("refresh_token=")


@pytest.mark.anyio
async def test_switch_to_account_without_membership_preserves_current_session(
    monkeypatch: pytest.MonkeyPatch,
    key_pair: tuple[rsa.RSAPrivateKey, str, str],
) -> None:
    _, private_pem, public_pem = key_pair
    identity = _identity()
    current = RefreshTokenSession(
        id="refresh-session-id",
        token_hash=hash_refresh_token("old-refresh"),
        family_id="old-family",
        identity_id=identity.id,
        user_id=identity.user_id,
        account_id=str(uuid4()),
        expires_at=datetime.now(UTC) + timedelta(days=30),
    )
    session = _Session(identity=identity, memberships=[])
    session.scalar = AsyncMock(return_value=current)
    monkeypatch.setattr(
        token_auth,
        "get_active_membership_role",
        AsyncMock(return_value=None),
    )
    response = Response()

    with pytest.raises(HTTPException) as exc:
        await token_auth.switch_account(
            token_auth.AccountSwitchRequest(account_id=UUID(str(uuid4()))),
            response,
            session,
            _settings(private_pem, public_pem),
            "old-refresh",
        )

    assert exc.value.status_code == 403
    session.execute.assert_not_awaited()
    session.add.assert_not_called()
    assert "set-cookie" not in response.headers


@pytest.mark.anyio
async def test_authorization_rejects_unknown_external_identity(
    monkeypatch: pytest.MonkeyPatch,
    key_pair: tuple[rsa.RSAPrivateKey, str, str],
) -> None:
    _, private_pem, public_pem = key_pair
    session = _Session(identity=_identity(), memberships=[])
    monkeypatch.setattr(
        token_auth,
        "resolve_user_id",
        AsyncMock(side_effect=LookupError("unknown identity")),
    )

    with pytest.raises(HTTPException) as exc:
        await token_auth.authorize_bitrix_user(
            token_auth.AuthorizationRequest(external_user_id="unknown"),
            Response(),
            None,
            session,
            _settings(private_pem, public_pem),
        )

    assert exc.value.status_code == 404
    session.add.assert_not_called()


@pytest.mark.anyio
async def test_authorization_rejects_user_without_active_memberships(
    monkeypatch: pytest.MonkeyPatch,
    key_pair: tuple[rsa.RSAPrivateKey, str, str],
) -> None:
    _, private_pem, public_pem = key_pair
    session = _Session(identity=_identity(), memberships=[])
    monkeypatch.setattr(
        token_auth,
        "resolve_user_id",
        AsyncMock(return_value="backend-user-id"),
    )

    with pytest.raises(HTTPException) as exc:
        await token_auth.authorize_bitrix_user(
            token_auth.AuthorizationRequest(external_user_id="145"),
            Response(),
            None,
            session,
            _settings(private_pem, public_pem),
        )

    assert exc.value.status_code == 403
    session.add.assert_not_called()


@pytest.mark.anyio
async def test_server_credential_accepts_configured_secret() -> None:
    secret = "s" * 32
    settings = Settings(
        _env_file=None,
        database_url=DATABASE_URL,
        auth_exchange_server_credential=secret,
    )
    credentials = HTTPAuthorizationCredentials(
        scheme="Bearer",
        credentials=secret,
    )

    assert (
        await token_auth.require_auth_exchange_server_credential(
            credentials,
            settings,
        )
        is None
    )


@pytest.mark.anyio
async def test_server_credential_rejects_missing_or_invalid_secret() -> None:
    settings = Settings(_env_file=None, database_url=DATABASE_URL)
    invalid_credentials = HTTPAuthorizationCredentials(
        scheme="Bearer",
        credentials="wrong",
    )

    with pytest.raises(HTTPException) as missing:
        await token_auth.require_auth_exchange_server_credential(
            None,
            settings,
        )
    assert getattr(missing.value, "status_code", None) == 503

    settings = Settings(
        _env_file=None,
        database_url=DATABASE_URL,
        auth_exchange_server_credential="s" * 32,
    )
    with pytest.raises(HTTPException) as invalid:
        await token_auth.require_auth_exchange_server_credential(
            invalid_credentials,
            settings,
        )
    assert getattr(invalid.value, "status_code", None) == 401


@pytest.mark.anyio
async def test_user_access_token_is_not_a_server_credential(
    key_pair: tuple[rsa.RSAPrivateKey, str, str],
) -> None:
    _, private_pem, public_pem = key_pair
    settings = _settings(private_pem, public_pem)
    settings = settings.model_copy(update={"auth_exchange_server_credential": SecretStr("s" * 32)})
    user_token = create_access_token(
        subject="145",
        account_id=str(uuid4()),
        scopes={"dialogs:read"},
        settings=settings,
    )
    credentials = HTTPAuthorizationCredentials(
        scheme="Bearer",
        credentials=user_token,
    )

    with pytest.raises(HTTPException) as invalid:
        await token_auth.require_auth_exchange_server_credential(
            credentials,
            settings,
        )
    assert getattr(invalid.value, "status_code", None) == 401
