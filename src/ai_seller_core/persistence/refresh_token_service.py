import secrets
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from enum import StrEnum
from hashlib import sha256
from uuid import uuid4

from sqlalchemy import select, update
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.persistence.models import RefreshTokenSession

REFRESH_TOKEN_TTL_DAYS = 30


class RefreshRotationStatus(StrEnum):
    ROTATED = "rotated"
    INVALID = "invalid"
    EXPIRED = "expired"
    REUSED = "reused"


@dataclass(frozen=True)
class RefreshRotation:
    status: RefreshRotationStatus
    session: RefreshTokenSession | None = None
    token: str | None = None


def hash_refresh_token(token: str) -> str:
    return sha256(token.encode("utf-8")).hexdigest()


async def create_refresh_token(
    session: AsyncSession,
    *,
    identity_id: str,
    user_id: str,
    account_id: str,
) -> str:
    token = secrets.token_urlsafe(32)
    session.add(
        RefreshTokenSession(
            token_hash=hash_refresh_token(token),
            family_id=str(uuid4()),
            identity_id=identity_id,
            user_id=user_id,
            account_id=account_id,
            expires_at=datetime.now(UTC) + timedelta(days=REFRESH_TOKEN_TTL_DAYS),
        )
    )
    await session.flush()
    return token


async def revoke_refresh_token_family(
    session: AsyncSession,
    *,
    family_id: str,
    revoked_at: datetime | None = None,
) -> None:
    await session.execute(
        update(RefreshTokenSession)
        .where(
            RefreshTokenSession.family_id == family_id,
            RefreshTokenSession.revoked_at.is_(None),
        )
        .values(revoked_at=revoked_at or datetime.now(UTC))
    )


async def rotate_refresh_token(
    session: AsyncSession,
    *,
    token: str,
) -> RefreshRotation:
    current = await session.scalar(
        select(RefreshTokenSession)
        .where(RefreshTokenSession.token_hash == hash_refresh_token(token))
        .with_for_update()
    )
    if current is None:
        return RefreshRotation(RefreshRotationStatus.INVALID)

    now = datetime.now(UTC)
    if current.revoked_at is not None:
        await revoke_refresh_token_family(
            session,
            family_id=current.family_id,
            revoked_at=now,
        )
        return RefreshRotation(RefreshRotationStatus.REUSED)

    if current.expires_at <= now:
        await revoke_refresh_token_family(
            session,
            family_id=current.family_id,
            revoked_at=now,
        )
        return RefreshRotation(RefreshRotationStatus.EXPIRED)

    next_token = secrets.token_urlsafe(32)
    next_hash = hash_refresh_token(next_token)
    current.revoked_at = now
    current.replaced_by_hash = next_hash
    next_session = RefreshTokenSession(
        token_hash=next_hash,
        family_id=current.family_id,
        identity_id=current.identity_id,
        user_id=current.user_id,
        account_id=current.account_id,
        expires_at=now + timedelta(days=REFRESH_TOKEN_TTL_DAYS),
    )
    session.add(next_session)
    await session.flush()
    return RefreshRotation(
        status=RefreshRotationStatus.ROTATED,
        session=next_session,
        token=next_token,
    )
