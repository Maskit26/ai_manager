from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock, Mock

import pytest

from ai_seller_core.persistence.models import RefreshTokenSession
from ai_seller_core.persistence.refresh_token_service import (
    RefreshRotationStatus,
    create_refresh_token,
    hash_refresh_token,
    rotate_refresh_token,
)


class _Session:
    def __init__(self, current: RefreshTokenSession | None = None) -> None:
        self.current = current
        self.add = Mock()
        self.flush = AsyncMock()
        self.scalar = AsyncMock(return_value=current)
        self.execute = AsyncMock()


@pytest.mark.anyio
async def test_create_refresh_token_persists_only_its_hash() -> None:
    session = _Session()
    before = datetime.now(UTC)

    token = await create_refresh_token(
        session,
        identity_id="identity-id",
        user_id="backend-user-id",
        account_id="account-id",
    )

    record = session.add.call_args.args[0]
    assert isinstance(record, RefreshTokenSession)
    assert record.token_hash == hash_refresh_token(token)
    assert record.token_hash != token
    assert record.identity_id == "identity-id"
    assert record.user_id == "backend-user-id"
    assert record.account_id == "account-id"
    assert (
        before + timedelta(days=30) <= record.expires_at <= datetime.now(UTC) + timedelta(days=30)
    )
    session.flush.assert_awaited_once()


@pytest.mark.anyio
async def test_rotation_revokes_previous_token_and_creates_a_new_token() -> None:
    current = RefreshTokenSession(
        id="session-id",
        token_hash=hash_refresh_token("old-token"),
        family_id="family-id",
        identity_id="identity-id",
        user_id="backend-user-id",
        account_id="account-id",
        expires_at=datetime.now(UTC) + timedelta(days=1),
    )
    session = _Session(current)

    rotation = await rotate_refresh_token(
        session,
        token="old-token",
    )

    assert rotation.status == RefreshRotationStatus.ROTATED
    assert rotation.token is not None
    assert current.revoked_at is not None
    assert current.replaced_by_hash == hash_refresh_token(rotation.token)
    next_session = session.add.call_args.args[0]
    assert next_session.family_id == current.family_id
    assert next_session.token_hash == hash_refresh_token(rotation.token)
    session.flush.assert_awaited_once()


@pytest.mark.anyio
async def test_reuse_of_revoked_refresh_token_revokes_its_family() -> None:
    current = RefreshTokenSession(
        id="session-id",
        token_hash=hash_refresh_token("old-token"),
        family_id="family-id",
        identity_id="identity-id",
        user_id="backend-user-id",
        account_id="account-id",
        expires_at=datetime.now(UTC) + timedelta(days=1),
        revoked_at=datetime.now(UTC) - timedelta(seconds=1),
    )
    session = _Session(current)

    rotation = await rotate_refresh_token(
        session,
        token="old-token",
    )

    assert rotation.status == RefreshRotationStatus.REUSED
    session.execute.assert_awaited_once()
    session.add.assert_not_called()


@pytest.mark.anyio
async def test_expired_refresh_token_is_rejected_and_revokes_its_family() -> None:
    current = RefreshTokenSession(
        id="session-id",
        token_hash=hash_refresh_token("old-token"),
        family_id="family-id",
        identity_id="identity-id",
        user_id="backend-user-id",
        account_id="account-id",
        expires_at=datetime.now(UTC) - timedelta(seconds=1),
    )
    session = _Session(current)

    rotation = await rotate_refresh_token(
        session,
        token="old-token",
    )

    assert rotation.status == RefreshRotationStatus.EXPIRED
    session.execute.assert_awaited_once()
    session.add.assert_not_called()
