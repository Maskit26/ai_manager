import hmac
from datetime import UTC, datetime
from typing import Annotated, Literal
from uuid import UUID

from fastapi import APIRouter, Cookie, Depends, HTTPException, Response, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, field_validator
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.api.auth import (
    BITRIX_IDENTITY_PROVIDER,
    AccessTokenSigningUnavailable,
    create_access_token,
)
from ai_seller_core.core.config import Settings, get_settings
from ai_seller_core.persistence.access_policy import AccountRole, scopes_for_role
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.identity_service import resolve_user_id
from ai_seller_core.persistence.membership_service import (
    get_active_membership_role,
    list_active_memberships_for_user,
)
from ai_seller_core.persistence.models import RefreshTokenSession, UserIdentity
from ai_seller_core.persistence.refresh_token_service import (
    REFRESH_TOKEN_TTL_DAYS,
    RefreshRotationStatus,
    create_refresh_token,
    hash_refresh_token,
    revoke_refresh_token_family,
    rotate_refresh_token,
)

router = APIRouter(tags=["authentication"])

_bearer_scheme = HTTPBearer(auto_error=False)
REFRESH_TOKEN_COOKIE = "refresh_token"
REFRESH_TOKEN_COOKIE_PATH = "/api/v1/auth"


class AuthorizationRequest(BaseModel):
    identity_provider: Literal["bitrix"] = BITRIX_IDENTITY_PROVIDER
    external_user_id: str
    account_id: UUID | None = None

    @field_validator("external_user_id")
    @classmethod
    def validate_external_user_id(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("external_user_id must not be empty")
        return value


class AccountSwitchRequest(BaseModel):
    account_id: UUID


class AccountOption(BaseModel):
    account_id: str
    role: AccountRole


class AccountSelectionRequiredResponse(BaseModel):
    status: Literal["account_selection_required"] = "account_selection_required"
    accounts: list[AccountOption]


class TokenGrantResponse(BaseModel):
    status: Literal["authenticated"] = "authenticated"
    access_token: str
    token_type: Literal["Bearer"] = "Bearer"
    expires_in: int
    account_id: str


def _set_refresh_cookie(response: Response, *, token: str, settings: Settings) -> None:
    response.set_cookie(
        key=REFRESH_TOKEN_COOKIE,
        value=token,
        max_age=REFRESH_TOKEN_TTL_DAYS * 24 * 60 * 60,
        httponly=True,
        secure=True,
        samesite="lax",
        path=REFRESH_TOKEN_COOKIE_PATH,
    )


def _clear_refresh_cookie(response: Response) -> None:
    response.delete_cookie(
        key=REFRESH_TOKEN_COOKIE,
        httponly=True,
        secure=True,
        samesite="lax",
        path=REFRESH_TOKEN_COOKIE_PATH,
    )


def _require_signing_configuration(settings: Settings) -> None:
    if settings.jwt_private_key is None or settings.jwt_active_kid is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Token issuance is not configured",
        )


async def require_auth_exchange_server_credential(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_bearer_scheme)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> None:
    expected = settings.auth_exchange_server_credential
    if expected is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Authentication exchange is not configured",
        )
    if credentials is None or not hmac.compare_digest(
        credentials.credentials,
        expected.get_secret_value(),
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid server credential",
            headers={"WWW-Authenticate": "Bearer"},
        )


def _make_grant(
    *,
    subject: str,
    account_id: str,
    role: AccountRole,
    settings: Settings,
) -> TokenGrantResponse:
    return TokenGrantResponse(
        access_token=create_access_token(
            subject=subject,
            account_id=account_id,
            scopes=scopes_for_role(role),
            settings=settings,
        ),
        expires_in=settings.jwt_access_token_ttl_minutes * 60,
        account_id=account_id,
    )


@router.post(
    "/auth/authorization",
    response_model=TokenGrantResponse | AccountSelectionRequiredResponse,
    summary="Выдать пользовательский токен по Bitrix ID",
    description=(
        "Вызывается серверным BFF Bitrix после проверки Bitrix-сессии и проверяет "
        "`AUTH_EXCHANGE_SERVER_CREDENTIAL` в Bearer-заголовке. Находит пользователя по "
        "внешнему Bitrix ID и выдаёт короткий пользовательский access-токен с refresh "
        "cookie. Если у пользователя несколько активных аккаунтов и аккаунт не указан, "
        "возвращает список для выбора."
    ),
)
async def authorize_bitrix_user(
    body: AuthorizationRequest,
    response: Response,
    _: Annotated[None, Depends(require_auth_exchange_server_credential)],
    session: Annotated[AsyncSession, Depends(get_session)],
    settings: Annotated[Settings, Depends(get_settings)],
) -> TokenGrantResponse | AccountSelectionRequiredResponse:
    _require_signing_configuration(settings)

    try:
        async with session.begin():
            try:
                user_id = await resolve_user_id(
                    session,
                    identity_provider=body.identity_provider,
                    external_user_id=body.external_user_id,
                )
            except LookupError as exc:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="External identity was not found",
                ) from exc
            identity = await session.scalar(
                select(UserIdentity).where(
                    UserIdentity.identity_provider == body.identity_provider,
                    UserIdentity.external_user_id == body.external_user_id,
                )
            )
            if identity is None or identity.user_id != user_id:
                raise HTTPException(
                    status_code=status.HTTP_404_NOT_FOUND,
                    detail="External identity was not found",
                )

            memberships = await list_active_memberships_for_user(
                session,
                user_id=user_id,
            )
            if not memberships:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="User has no active account memberships",
                )

            if body.account_id is None and len(memberships) > 1:
                return AccountSelectionRequiredResponse(
                    accounts=[
                        AccountOption(account_id=account_id, role=role)
                        for account_id, role in memberships
                    ]
                )

            selected_account_id = (
                str(body.account_id) if body.account_id is not None else memberships[0][0]
            )
            selected_role = next(
                (role for account_id, role in memberships if account_id == selected_account_id),
                None,
            )
            if selected_role is None:
                raise HTTPException(
                    status_code=status.HTTP_403_FORBIDDEN,
                    detail="User has no active membership in the requested account",
                )

            refresh_token = await create_refresh_token(
                session,
                identity_id=identity.id,
                user_id=user_id,
                account_id=selected_account_id,
            )
            grant = _make_grant(
                subject=body.external_user_id,
                account_id=selected_account_id,
                role=selected_role,
                settings=settings,
            )
    except AccessTokenSigningUnavailable as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Token issuance is not configured",
        ) from exc

    if isinstance(grant, AccountSelectionRequiredResponse):
        return grant
    _set_refresh_cookie(response, token=refresh_token, settings=settings)
    return grant


@router.post(
    "/auth/refresh",
    response_model=TokenGrantResponse,
    summary="Обновление access-токена",
    description=(
        "Принимает refresh-токен только из HttpOnly cookie, проверяет и ротирует его, "
        "заново проверяет Bitrix identity и активное членство, затем возвращает новый "
        "access-токен и устанавливает новую refresh cookie. Повторное использование "
        "отозванного токена отзывает всю цепочку."
    ),
)
async def refresh_access_token(
    response: Response,
    session: Annotated[AsyncSession, Depends(get_session)],
    settings: Annotated[Settings, Depends(get_settings)],
    refresh_token: Annotated[str | None, Cookie(alias=REFRESH_TOKEN_COOKIE)] = None,
) -> TokenGrantResponse:
    if not refresh_token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Refresh token is required",
        )
    _require_signing_configuration(settings)

    failure_status: int | None = None
    failure_detail: str | None = None
    grant: TokenGrantResponse | None = None
    rotated_token: str | None = None

    async with session.begin():
        rotation = await rotate_refresh_token(
            session,
            token=refresh_token,
        )
        if rotation.status != RefreshRotationStatus.ROTATED:
            if rotation.status == RefreshRotationStatus.REUSED:
                failure_status = status.HTTP_401_UNAUTHORIZED
                failure_detail = "Refresh token is invalid or expired"
            elif rotation.status == RefreshRotationStatus.EXPIRED:
                failure_status = status.HTTP_401_UNAUTHORIZED
                failure_detail = "Refresh token is invalid or expired"
            else:
                failure_status = status.HTTP_401_UNAUTHORIZED
                failure_detail = "Refresh token is invalid or expired"
        else:
            refresh_session = rotation.session
            if refresh_session is None or rotation.token is None:
                raise RuntimeError("Successful refresh rotation is missing its new token")
            identity = await session.get(UserIdentity, refresh_session.identity_id)
            if (
                identity is None
                or identity.user_id != refresh_session.user_id
                or identity.identity_provider != BITRIX_IDENTITY_PROVIDER
            ):
                await revoke_refresh_token_family(
                    session,
                    family_id=refresh_session.family_id,
                )
                failure_status = status.HTTP_401_UNAUTHORIZED
                failure_detail = "Refresh token identity is no longer valid"
            else:
                role = await get_active_membership_role(
                    session,
                    account_id=refresh_session.account_id,
                    user_id=refresh_session.user_id,
                )
                if role is None:
                    await revoke_refresh_token_family(
                        session,
                        family_id=refresh_session.family_id,
                    )
                    failure_status = status.HTTP_403_FORBIDDEN
                    failure_detail = "User has no active membership in the account"
                else:
                    grant = _make_grant(
                        subject=identity.external_user_id,
                        account_id=refresh_session.account_id,
                        role=role,
                        settings=settings,
                    )
                    rotated_token = rotation.token

    if failure_status is not None:
        _clear_refresh_cookie(response)
        raise HTTPException(status_code=failure_status, detail=failure_detail)
    if grant is None or rotated_token is None:
        raise RuntimeError("Refresh rotation completed without issuing a token pair")

    _set_refresh_cookie(response, token=rotated_token, settings=settings)
    return grant


@router.post(
    "/auth/switch-account",
    response_model=TokenGrantResponse,
    summary="Переключение аккаунта",
    description=(
        "Принимает UUID целевого аккаунта и refresh-токен из HttpOnly cookie. "
        "Проверяет активное членство, отзывает прежнюю refresh-family и выдаёт токены "
        "для выбранного аккаунта. При отказе из-за отсутствия членства текущая сессия сохраняется."
    ),
)
async def switch_account(
    body: AccountSwitchRequest,
    response: Response,
    session: Annotated[AsyncSession, Depends(get_session)],
    settings: Annotated[Settings, Depends(get_settings)],
    refresh_token: Annotated[str | None, Cookie(alias=REFRESH_TOKEN_COOKIE)] = None,
) -> TokenGrantResponse:
    if not refresh_token:
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Refresh token is required",
        )
    _require_signing_configuration(settings)

    failure_status: int | None = None
    failure_detail: str | None = None
    grant: TokenGrantResponse | None = None
    next_refresh_token: str | None = None

    async with session.begin():
        current = await session.scalar(
            select(RefreshTokenSession)
            .where(RefreshTokenSession.token_hash == hash_refresh_token(refresh_token))
            .with_for_update()
        )
        if current is None:
            failure_status = status.HTTP_401_UNAUTHORIZED
            failure_detail = "Refresh token is invalid or expired"
        elif current.revoked_at is not None:
            await revoke_refresh_token_family(
                session,
                family_id=current.family_id,
            )
            failure_status = status.HTTP_401_UNAUTHORIZED
            failure_detail = "Refresh token is invalid or expired"
        elif current.expires_at <= datetime.now(UTC):
            await revoke_refresh_token_family(
                session,
                family_id=current.family_id,
            )
            failure_status = status.HTTP_401_UNAUTHORIZED
            failure_detail = "Refresh token is invalid or expired"
        else:
            identity = await session.get(UserIdentity, current.identity_id)
            if (
                identity is None
                or identity.user_id != current.user_id
                or identity.identity_provider != BITRIX_IDENTITY_PROVIDER
            ):
                await revoke_refresh_token_family(
                    session,
                    family_id=current.family_id,
                )
                failure_status = status.HTTP_401_UNAUTHORIZED
                failure_detail = "Refresh token identity is no longer valid"
            else:
                target_account_id = str(body.account_id)
                role = await get_active_membership_role(
                    session,
                    account_id=target_account_id,
                    user_id=current.user_id,
                )
                if role is None:
                    failure_status = status.HTTP_403_FORBIDDEN
                    failure_detail = "User has no active membership in the requested account"
                else:
                    await revoke_refresh_token_family(
                        session,
                        family_id=current.family_id,
                    )
                    next_refresh_token = await create_refresh_token(
                        session,
                        identity_id=current.identity_id,
                        user_id=current.user_id,
                        account_id=target_account_id,
                    )
                    grant = _make_grant(
                        subject=identity.external_user_id,
                        account_id=target_account_id,
                        role=role,
                        settings=settings,
                    )

    if failure_status is not None:
        if failure_status == status.HTTP_401_UNAUTHORIZED:
            _clear_refresh_cookie(response)
        raise HTTPException(status_code=failure_status, detail=failure_detail)
    if grant is None or next_refresh_token is None:
        raise RuntimeError("Account switch completed without issuing a token pair")

    _set_refresh_cookie(response, token=next_refresh_token, settings=settings)
    return grant
