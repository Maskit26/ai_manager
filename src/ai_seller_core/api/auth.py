"""JWT authentication and request principal construction."""

from __future__ import annotations

from collections.abc import Iterable
from dataclasses import dataclass
from datetime import datetime
from time import time
from typing import Annotated, Any
from uuid import UUID

import jwt
from cryptography.exceptions import UnsupportedAlgorithm
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from fastapi import Depends, HTTPException, status
from fastapi.security import (
    HTTPAuthorizationCredentials,
    HTTPBearer,
    SecurityScopes,
)
from pydantic import ValidationError
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.core.config import Settings, get_settings
from ai_seller_core.dialog.settings import BUYER_CONTEXT_TTL, BuyerContext
from ai_seller_core.persistence.access_policy import (
    Principal,
    missing_scopes,
    scopes_for_role,
)
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.identity_service import resolve_user_id
from ai_seller_core.persistence.membership_service import (
    get_active_membership_role,
)

BITRIX_IDENTITY_PROVIDER = "bitrix"
_bearer_scheme = HTTPBearer(auto_error=False)


class InvalidAccessToken(ValueError):
    """Raised when a bearer token does not meet the access-token contract."""


class UnknownIdentityError(LookupError):
    """Raised when a verified token subject has no unique backend mapping."""


class ActiveMembershipRequired(PermissionError):
    """Raised when the mapped user has no active membership in the token account."""


@dataclass(frozen=True)
class VerifiedAccessToken:
    subject: str
    account_id: str
    scopes: frozenset[str]


def validate_public_keyring(settings: Settings) -> None:
    for key_id, pem in settings.jwt_public_keys.items():
        try:
            public_key = serialization.load_pem_public_key(pem.strip().encode("utf-8"))
        except (TypeError, ValueError, UnsupportedAlgorithm) as exc:
            raise ValueError(f"JWT public key {key_id!r} must be a valid PEM public key") from exc

        if not isinstance(public_key, rsa.RSAPublicKey):
            raise ValueError(f"JWT public key {key_id!r} must be an RSA key")
        if public_key.key_size < 2048:
            raise ValueError(f"JWT public key {key_id!r} must be at least 2048 bits")


def validate_signing_key(settings: Settings) -> None:
    if settings.jwt_private_key is None and settings.jwt_active_kid is None:
        return
    if settings.jwt_private_key is None or settings.jwt_active_kid is None:
        raise ValueError("JWT_PRIVATE_KEY and JWT_ACTIVE_KID must be configured together")

    try:
        private_key = serialization.load_pem_private_key(
            settings.jwt_private_key.get_secret_value().encode("utf-8"),
            password=None,
        )
    except (TypeError, ValueError, UnsupportedAlgorithm) as exc:
        raise ValueError("JWT_PRIVATE_KEY must be a valid unencrypted RSA private key") from exc

    if not isinstance(private_key, rsa.RSAPrivateKey):
        raise ValueError("JWT_PRIVATE_KEY must be an RSA private key")
    if private_key.key_size < 2048:
        raise ValueError("JWT_PRIVATE_KEY must be at least 2048 bits")

    public_key_pem = settings.jwt_public_keys.get(settings.jwt_active_kid)
    if public_key_pem is None:
        raise ValueError("JWT_ACTIVE_KID must identify a key in JWT_PUBLIC_KEYS")
    try:
        public_key = serialization.load_pem_public_key(public_key_pem.strip().encode("utf-8"))
    except (TypeError, ValueError, UnsupportedAlgorithm) as exc:
        raise ValueError("The active JWT public key must be a valid PEM public key") from exc
    if not isinstance(public_key, rsa.RSAPublicKey):
        raise ValueError("The active JWT public key must be RSA")

    private_public_bytes = private_key.public_key().public_bytes(
        serialization.Encoding.DER,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    configured_public_bytes = public_key.public_bytes(
        serialization.Encoding.DER,
        serialization.PublicFormat.SubjectPublicKeyInfo,
    )
    if private_public_bytes != configured_public_bytes:
        raise ValueError("JWT_PRIVATE_KEY does not match the public key for JWT_ACTIVE_KID")


class AccessTokenSigningUnavailable(RuntimeError):
    pass


def create_access_token(
    *,
    subject: str,
    account_id: str,
    scopes: Iterable[str],
    settings: Settings | None = None,
) -> str:
    settings = settings or get_settings()

    issued_at = int(time())
    payload = {
        "iss": settings.jwt_issuer,
        "aud": settings.jwt_audience,
        "sub": subject,
        "account_id": account_id,
        "scopes": sorted(set(scopes)),
        "iat": issued_at,
        "nbf": issued_at,
        "exp": issued_at + settings.jwt_access_token_ttl_minutes * 60,
    }
    return _sign_token(payload, settings)


def verify_access_token(token: str, settings: Settings | None = None) -> VerifiedAccessToken:
    settings = settings or get_settings()
    claims = _decode_token(
        token,
        settings,
        audience=settings.jwt_audience,
        required_claims=["sub", "account_id", "scopes", "iat", "nbf", "exp", "iss", "aud"],
    )

    subject = claims.get("sub")
    if not isinstance(subject, str) or not subject.strip():
        raise InvalidAccessToken("Bearer token subject is invalid")

    raw_account_id = claims.get("account_id")
    if not isinstance(raw_account_id, str):
        raise InvalidAccessToken("Bearer token account ID is invalid")
    try:
        canonical_account_id = str(UUID(raw_account_id))
    except ValueError as exc:
        raise InvalidAccessToken("Bearer token account ID is invalid") from exc
    if raw_account_id != canonical_account_id:
        raise InvalidAccessToken("Bearer token account ID is not canonical")

    raw_scopes = claims.get("scopes")
    if not isinstance(raw_scopes, list) or any(
        not isinstance(scope, str) or not scope or scope != scope.strip() for scope in raw_scopes
    ):
        raise InvalidAccessToken("Bearer token scopes must be an array of strings")

    issued_at = claims.get("iat")
    not_before = claims.get("nbf")
    expires_at = claims.get("exp")
    if (
        isinstance(issued_at, bool)
        or not isinstance(issued_at, (int, float))
        or isinstance(not_before, bool)
        or not isinstance(not_before, (int, float))
        or isinstance(expires_at, bool)
        or not isinstance(expires_at, (int, float))
    ):
        raise InvalidAccessToken("Bearer token timestamps are invalid")
    if issued_at > time():
        raise InvalidAccessToken("Bearer token was issued in the future")
    ttl_seconds = expires_at - issued_at
    max_ttl_seconds = settings.jwt_access_token_ttl_minutes * 60
    if ttl_seconds <= 0 or ttl_seconds > max_ttl_seconds:
        raise InvalidAccessToken("Bearer token exceeds the maximum TTL")

    return VerifiedAccessToken(
        subject=subject,
        account_id=canonical_account_id,
        scopes=frozenset(raw_scopes),
    )


async def _build_principal_in_transaction(
    session: AsyncSession, token: VerifiedAccessToken
) -> Principal:
    try:
        user_id = await resolve_user_id(
            session,
            identity_provider=BITRIX_IDENTITY_PROVIDER,
            external_user_id=token.subject,
        )
    except LookupError as exc:
        raise UnknownIdentityError("Token subject has no unique backend mapping") from exc

    role = await get_active_membership_role(session, account_id=token.account_id, user_id=user_id)
    if role is None:
        raise ActiveMembershipRequired("Token subject has no active membership in the account")

    return Principal(
        user_id=user_id,
        account_id=token.account_id,
        role=role,
        scopes=token.scopes.intersection(scopes_for_role(role)),
    )


async def build_principal(session: AsyncSession, token: VerifiedAccessToken) -> Principal:
    if session.in_transaction():
        return await _build_principal_in_transaction(session, token)

    async with session.begin():
        return await _build_principal_in_transaction(session, token)


async def get_current_principal(
    security_scopes: SecurityScopes,
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer_scheme)],
    session: Annotated[AsyncSession, Depends(get_session)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> Principal:
    if credentials is None or credentials.scheme.casefold() != "bearer":
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Not authenticated",
            headers={"WWW-Authenticate": "Bearer"},
        )

    try:
        token = verify_access_token(credentials.credentials, settings)
    except InvalidAccessToken:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication credentials",
            headers={"WWW-Authenticate": "Bearer"},
        ) from None

    try:
        principal = await build_principal(session, token)
    except UnknownIdentityError:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid authentication credentials",
            headers={"WWW-Authenticate": "Bearer"},
        ) from None
    except ActiveMembershipRequired:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Active account membership required",
        ) from None

    missing = missing_scopes(principal, security_scopes.scopes)
    if missing:
        required_scope = " ".join(sorted(missing))
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Insufficient scope",
            headers={
                "WWW-Authenticate": (f'Bearer error="insufficient_scope", scope="{required_scope}"')
            },
        )

    return principal


class InvalidBuyerContext(Exception):
    pass


def create_buyer_token(
    context: BuyerContext, *, expires_at: datetime, settings: Settings | None = None
) -> str:
    settings = settings or get_settings()
    issued_at = expires_at - BUYER_CONTEXT_TTL
    return _sign_token(
        {
            **context.model_dump(),
            "iss": settings.jwt_issuer,
            "aud": f"{settings.jwt_audience}:buyer_chat",
            "sub": context.identity_id,
            "iat": int(issued_at.timestamp()),
            "nbf": int(issued_at.timestamp()),
            "exp": int(expires_at.timestamp()),
        },
        settings,
        token_type="buyer_chat",
    )


def verify_buyer_token(token: str, *, settings: Settings | None = None) -> BuyerContext:
    settings = settings or get_settings()
    try:
        if not token or len(token) > 16384:
            raise InvalidBuyerContext()
        claims = _decode_token(
            token,
            settings,
            audience=f"{settings.jwt_audience}:buyer_chat",
            required_claims=[*BuyerContext.model_fields, "sub", "iat", "nbf", "exp", "iss", "aud"],
            token_type="buyer_chat",
        )
        if (
            any(type(claims[k]) is not int for k in ("iat", "nbf", "exp"))
            or claims["exp"] - claims["iat"] > int(BUYER_CONTEXT_TTL.total_seconds())
            or claims["exp"] <= claims["iat"]
            or claims["nbf"] != claims["iat"]
            or claims["sub"] != claims["identity_id"]
        ):
            raise InvalidBuyerContext()
        return BuyerContext.model_validate({k: claims[k] for k in BuyerContext.model_fields})
    except (InvalidAccessToken, ValidationError, KeyError, TypeError, ValueError):
        raise InvalidBuyerContext() from None


def _sign_token(payload: dict[str, Any], settings: Settings, *, token_type: str = "JWT") -> str:
    if settings.jwt_private_key is None or settings.jwt_active_kid is None:
        raise AccessTokenSigningUnavailable("JWT signing is not configured")
    return jwt.encode(
        payload,
        settings.jwt_private_key.get_secret_value(),
        algorithm="RS256",
        headers={"kid": settings.jwt_active_kid, "typ": token_type},
    )


def _decode_token(
    token: str,
    settings: Settings,
    *,
    audience: str,
    required_claims: list[str],
    token_type: str | None = None,
) -> dict[str, Any]:
    if not token:
        raise InvalidAccessToken("Bearer token is empty")
    try:
        header = jwt.get_unverified_header(token)
    except jwt.PyJWTError as exc:
        raise InvalidAccessToken("Bearer token header is invalid") from exc
    key_id = header.get("kid")
    if header.get("alg") != "RS256":
        raise InvalidAccessToken("Bearer token must use RS256")
    if not isinstance(key_id, str) or not key_id:
        raise InvalidAccessToken("Bearer token has no key ID")
    public_key = settings.jwt_public_keys.get(key_id)
    if public_key is None:
        raise InvalidAccessToken("Bearer token key ID is unknown")
    if token_type is not None and header.get("typ") != token_type:
        raise InvalidAccessToken("Bearer token has an invalid purpose")
    try:
        return jwt.decode(
            token,
            public_key,
            algorithms=["RS256"],
            issuer=settings.jwt_issuer,
            audience=audience,
            options={"require": required_claims},
        )
    except jwt.PyJWTError as exc:
        raise InvalidAccessToken("Bearer token claims or signature are invalid") from exc
