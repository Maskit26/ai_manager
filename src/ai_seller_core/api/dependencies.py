import hmac
import re
from typing import Annotated

import httpx
from fastapi import Depends, Header, HTTPException, Request, Security, status
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.api.auth import (
    InvalidBuyerContext,
    get_current_principal,
    verify_buyer_token,
)
from ai_seller_core.core.config import Settings, get_settings
from ai_seller_core.dialog.settings import BuyerContext
from ai_seller_core.persistence.access_policy import (
    AccountRole,
    AuthorizationError,
    PlatformPrincipal,
    Principal,
)
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.customer_service import (
    CustomerCollectionError,
)
from ai_seller_core.persistence.fake_payment_provider import FakePaymentProvider
from ai_seller_core.persistence.payment_service import (
    PaymentProvider,
    PaymentProviderNotConfiguredError,
)

_platform_admin_bearer_scheme = HTTPBearer(auto_error=False)
_PLATFORM_TEMPLATE_WRITE_SCOPE = "platform:templates:write"


def get_max_api_client(request: Request) -> httpx.AsyncClient:
    client = getattr(request.app.state, "max_api_client", None)
    if client is None:
        raise RuntimeError("MAX API client is not initialized")
    return client


DatabaseSession = Annotated[AsyncSession, Depends(get_session)]
MaxApiClient = Annotated[httpx.AsyncClient, Depends(get_max_api_client)]
AccountReader = Annotated[
    Principal,
    Security(get_current_principal, scopes=["account:read"]),
]
ProjectReader = Annotated[
    Principal,
    Security(get_current_principal, scopes=["projects:read"]),
]
ProjectManager = Annotated[
    Principal,
    Security(get_current_principal, scopes=["projects:write"]),
]
AccountMemberReader = Annotated[
    Principal,
    Security(get_current_principal, scopes=["members:read"]),
]
AccountMemberWriter = Annotated[
    Principal,
    Security(get_current_principal, scopes=["members:write"]),
]
AgentReader = Annotated[
    Principal,
    Security(get_current_principal, scopes=["agents:read"]),
]
AgentWriter = Annotated[
    Principal,
    Security(get_current_principal, scopes=["agents:write"]),
]
DialogReader = Annotated[
    Principal,
    Security(get_current_principal, scopes=["dialogs:read"]),
]
DialogWriter = Annotated[
    Principal,
    Security(get_current_principal, scopes=["dialogs:write"]),
]
BillingReader = Annotated[
    Principal,
    Security(get_current_principal, scopes=["billing:read"]),
]
BillingWriter = Annotated[
    Principal,
    Security(get_current_principal, scopes=["billing:write"]),
]


def require_billing_admin(principal: BillingWriter) -> Principal:
    if principal.role not in {AccountRole.OWNER, AccountRole.ADMIN}:
        raise AuthorizationError("Billing write access is restricted to account owners and admins")
    return principal


BillingAdminWriter = Annotated[Principal, Depends(require_billing_admin)]


def get_payment_provider(request: Request) -> PaymentProvider:
    settings = getattr(request.app.state, "settings", None) or get_settings()
    provider = getattr(request.app.state, "payment_provider", None)
    if provider is not None:
        if isinstance(provider, FakePaymentProvider) and settings.app_env not in {
            "local",
            "development",
            "test",
        }:
            raise PaymentProviderNotConfiguredError(
                "The fake payment provider is not allowed in this deployment profile"
            )
        return provider
    if settings.app_env in {"local", "development", "test"}:
        provider = FakePaymentProvider()
        request.app.state.payment_provider = provider
        return provider
    raise PaymentProviderNotConfiguredError(
        "No payment provider is configured for this deployment profile"
    )


BillingPaymentProvider = Annotated[PaymentProvider, Depends(get_payment_provider)]


def require_idempotency_key(
    value: Annotated[
        str,
        Header(alias="Idempotency-Key", min_length=1, max_length=200),
    ],
) -> str:
    if not value.strip():
        raise HTTPException(
            status_code=status.HTTP_422_UNPROCESSABLE_ENTITY,
            detail="Idempotency-Key must not be empty",
        )
    return value


async def require_platform_admin_credential(
    credentials: Annotated[
        HTTPAuthorizationCredentials | None,
        Depends(_platform_admin_bearer_scheme),
    ],
    settings: Annotated[Settings, Depends(get_settings)],
) -> PlatformPrincipal:
    expected = settings.platform_admin_api_key
    if expected is None:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="Platform administration is not configured",
        )
    if credentials is None or not hmac.compare_digest(
        credentials.credentials,
        expected.get_secret_value(),
    ):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Invalid platform administrator credential",
            headers={"WWW-Authenticate": "Bearer"},
        )
    return PlatformPrincipal(
        user_id="platform-admin-api-key",
        scopes=frozenset({_PLATFORM_TEMPLATE_WRITE_SCOPE}),
    )


PlatformAdmin = Annotated[
    PlatformPrincipal,
    Depends(require_platform_admin_credential),
]

IdempotencyKey = Annotated[str, Depends(require_idempotency_key)]


def require_customer_context_idempotency_key(key: str | None) -> str:
    if key is None:
        raise CustomerCollectionError(428, "PRECONDITION_REQUIRED", "Idempotency-Key is required")
    if not key.strip() or len(key) > 200:
        raise CustomerCollectionError(422, "validation_error", "Invalid Idempotency-Key")
    return key


def parse_customer_collection_revision(value: str | None) -> int:
    if value is None:
        raise CustomerCollectionError(428, "PRECONDITION_REQUIRED", "If-Match is required")
    if not re.fullmatch(r'"[1-9][0-9]{0,9}"', value):
        raise CustomerCollectionError(422, "validation_error", "Invalid If-Match")
    return int(value[1:-1])


_buyer_bearer = HTTPBearer(auto_error=False, scheme_name="BuyerChat")


def get_buyer_context(
    credentials: Annotated[HTTPAuthorizationCredentials | None, Depends(_buyer_bearer)],
) -> BuyerContext:
    if credentials is None or credentials.scheme.casefold() != "bearer":
        raise CustomerCollectionError(401, "invalid_buyer_context", "Buyer context is required")
    try:
        return verify_buyer_token(credentials.credentials)
    except InvalidBuyerContext:
        raise CustomerCollectionError(
            401, "invalid_buyer_context", "Invalid buyer context"
        ) from None


BuyerPrincipal = Annotated[BuyerContext, Depends(get_buyer_context)]
