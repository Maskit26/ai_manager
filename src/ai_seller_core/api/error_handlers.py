import logging
from uuid import uuid4

from fastapi import FastAPI, Request
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from starlette.exceptions import HTTPException as StarletteHTTPException

from ai_seller_core.api.auth import (
    ActiveMembershipRequired,
    InvalidAccessToken,
    UnknownIdentityError,
)
from ai_seller_core.api.v1.test_chats import AgentTestChatApiError
from ai_seller_core.persistence.access_policy import AuthorizationError
from ai_seller_core.persistence.agent_releases import (
    AgentAlreadyExistsError,
    AgentConfigValidationError,
    AgentDraftPreconditionError,
    AgentDraftRevisionConflictError,
)
from ai_seller_core.persistence.dialog_settings_service import (
    DialogSettingsPreconditionError,
    DialogSettingsRevisionConflictError,
)
from ai_seller_core.persistence.entitlements_service import EntitlementAccessError
from ai_seller_core.persistence.idempotency_service import IdempotencyConflictError
from ai_seller_core.persistence.identity_service import IdentityConflictError
from ai_seller_core.persistence.knowledge_service import (
    KnowledgeDocumentsRequiredError,
)
from ai_seller_core.persistence.membership_service import MembershipError
from ai_seller_core.persistence.payment_service import (
    BillingCatalogConfigurationError,
    BillingPeriodNotFoundError,
    PaymentProviderNotConfiguredError,
    PaymentWorkflowError,
)
from ai_seller_core.persistence.price_service import CatalogUploadError
from ai_seller_core.persistence.project_service import (
    ProjectRestoreConflictError,
    ProjectStateConflictError,
)

logger = logging.getLogger(__name__)

_HTTP_ERROR_CODES = {
    400: "bad_request",
    401: "unauthorized",
    402: "payment_required",
    403: "forbidden",
    404: "not_found",
    409: "conflict",
    413: "payload_too_large",
    415: "unsupported_media_type",
    422: "validation_error",
    429: "rate_limited",
}

_HTTP_ERROR_MESSAGES = {
    400: "Bad request",
    401: "Authentication required",
    402: "Payment required",
    403: "Insufficient permission",
    404: "Resource not found",
    409: "Request conflicts with current state",
    413: "Request body is too large",
    415: "Unsupported media type",
    422: "Request validation failed",
    429: "Too many requests",
}


def _error_response(
    request: Request,
    *,
    status_code: int,
    code: str,
    message: str,
    details: list[dict[str, str]] | None = None,
    headers: dict[str, str] | None = None,
) -> JSONResponse:
    request_id = _request_id(request)
    error_body: dict[str, object] = {
        "code": code,
        "message": message,
        "request_id": request_id,
    }
    if details:
        error_body["details"] = details
    if (
        request.url.path.startswith("/api/v1/chat/")
        or request.url.path.endswith("/customer-contexts")
        or request.url.path.endswith("/customer-collection-settings")
    ):
        headers = {**(headers or {}), "Cache-Control": "no-store"}
    return JSONResponse(
        status_code=status_code,
        content={"error": error_body},
        headers=headers,
    )


def _request_id(request: Request) -> str:
    request_id = getattr(request.state, "request_id", None)
    if request_id is None:
        request_id = str(uuid4())
        request.state.request_id = request_id
    return request_id


def _forbidden_reason(exc: Exception) -> str:
    if isinstance(exc, ActiveMembershipRequired):
        return "active_membership_required"
    if isinstance(exc, StarletteHTTPException):
        if exc.detail == "Insufficient scope":
            return "insufficient_scope"
        return "http_forbidden"
    if isinstance(exc, AuthorizationError):
        return {
            "Role is not authorized to access this project": "project_role_denied",
            "Principal is not authorized to access this dialog": "dialog_access_denied",
            "Only the assigned operator can resolve this escalation": "assigned_operator_required",
            "Required access scope is missing": "required_scope_missing",
        }.get(str(exc), "authorization_denied")
    return "unclassified_forbidden"


def _log_forbidden(request: Request, exc: Exception) -> None:
    logger.warning(
        "Forbidden request",
        extra={
            "request_id": _request_id(request),
            "status": 403,
            "error_type": type(exc).__name__,
            "error_reason": _forbidden_reason(exc),
        },
    )


async def handle_http_error(
    request: Request,
    exc: StarletteHTTPException,
) -> JSONResponse:
    status_code = exc.status_code
    if status_code == 403:
        _log_forbidden(request, exc)
    return _error_response(
        request,
        status_code=status_code,
        code=_HTTP_ERROR_CODES.get(status_code, "http_error"),
        message=(
            "Internal server error"
            if status_code >= 500
            else _HTTP_ERROR_MESSAGES.get(status_code, "Request failed")
        ),
        headers=exc.headers,
    )


async def handle_request_validation_error(
    request: Request,
    exc: RequestValidationError,
) -> JSONResponse:
    errors = exc.errors()
    if request.url.path.endswith("/dialog-settings") and any(
        error.get("loc", ()) and error["loc"][0] == "body" for error in errors
    ):
        return _error_response(
            request,
            status_code=422,
            code="INVALID_DIALOG_SETTINGS",
            message="Dialog settings are invalid",
            details=[
                {
                    "field": ".".join(
                        str(part)
                        for part in error.get("loc", ())
                        if part not in {"body", "query", "path"}
                    )
                    or "settings",
                    "reason": str(error.get("msg", error.get("type", "invalid_value"))),
                }
                for error in errors
                if error.get("loc", ()) and error["loc"][0] == "body"
            ],
        )

    details = []
    for error in errors:
        location = error.get("loc", ())
        field = ".".join(str(part) for part in location if part not in {"body", "query", "path"})
        details.append(
            {
                "field": field or "request",
                "reason": str(error.get("type", "invalid_value")),
            }
        )
    return _error_response(
        request,
        status_code=422,
        code="validation_error",
        message="Request validation failed",
        details=details,
    )


async def handle_unauthorized_error(request: Request, _exc: Exception) -> JSONResponse:
    return _error_response(
        request,
        status_code=401,
        code="unauthorized",
        message="Authentication required",
    )


async def handle_forbidden_error(request: Request, exc: Exception) -> JSONResponse:
    _log_forbidden(request, exc)
    return _error_response(
        request,
        status_code=403,
        code="forbidden",
        message="Insufficient permission",
    )


async def handle_not_found_error(request: Request, _exc: Exception) -> JSONResponse:
    return _error_response(
        request,
        status_code=404,
        code="not_found",
        message="Resource not found",
    )


async def handle_agent_test_chat_error(
    request: Request,
    exc: AgentTestChatApiError,
) -> JSONResponse:
    return _error_response(
        request,
        status_code=exc.status_code,
        code=exc.code,
        message=str(exc),
    )


async def handle_conflict_error(request: Request, _exc: Exception) -> JSONResponse:
    return _error_response(
        request,
        status_code=409,
        code="conflict",
        message="Request conflicts with current state",
    )


async def handle_dialog_settings_conflict_error(
    request: Request,
    exc: DialogSettingsRevisionConflictError,
) -> JSONResponse:
    return _error_response(
        request,
        status_code=409,
        code="SETTINGS_REVISION_CONFLICT",
        message="Dialog settings revision is stale",
        details=[
            {
                "field": "If-Match",
                "reason": f'Current revision is "{exc.current_revision}"',
            }
        ],
    )


async def handle_agent_draft_revision_conflict_error(
    request: Request,
    exc: AgentDraftRevisionConflictError,
) -> JSONResponse:
    return _error_response(
        request,
        status_code=409,
        code="DRAFT_REVISION_CONFLICT",
        message=str(exc),
        details=[{"field": "If-Match", "current_revision": exc.current_revision}],
    )


async def handle_agent_draft_precondition_error(
    request: Request,
    exc: AgentDraftPreconditionError,
) -> JSONResponse:
    return _error_response(
        request,
        status_code=428,
        code="PRECONDITION_REQUIRED",
        message=str(exc),
        details=[{"field": "If-Match", "reason": str(exc)}],
    )


async def handle_dialog_settings_precondition_error(
    request: Request,
    exc: DialogSettingsPreconditionError,
) -> JSONResponse:
    return _error_response(
        request,
        status_code=428,
        code="PRECONDITION_REQUIRED",
        message=str(exc),
        details=[{"field": "If-Match", "reason": str(exc)}],
    )


async def handle_idempotency_conflict_error(
    request: Request,
    _exc: IdempotencyConflictError,
) -> JSONResponse:
    return _error_response(
        request,
        status_code=409,
        code="idempotency_conflict",
        message="Idempotency-Key was already used with a different request",
    )


async def handle_entitlement_access_error(
    request: Request,
    exc: EntitlementAccessError,
) -> JSONResponse:
    return _error_response(
        request,
        status_code=exc.status_code,
        code=exc.code,
        message=str(exc),
    )


async def handle_payment_workflow_error(
    request: Request,
    _exc: PaymentWorkflowError,
) -> JSONResponse:
    return _error_response(
        request,
        status_code=409,
        code="billing_conflict",
        message="Billing request conflicts with the current state",
    )


async def handle_billing_period_error(
    request: Request,
    _exc: BillingPeriodNotFoundError,
) -> JSONResponse:
    return _error_response(
        request,
        status_code=422,
        code="invalid_billing_period",
        message="Billing period is not available for this plan",
    )


async def handle_payment_provider_error(
    request: Request,
    _exc: PaymentProviderNotConfiguredError,
) -> JSONResponse:
    return _error_response(
        request,
        status_code=503,
        code="payment_provider_unavailable",
        message="Payment provider is not configured",
    )


async def handle_billing_catalog_error(
    request: Request,
    exc: BillingCatalogConfigurationError,
) -> JSONResponse:
    logger.error("Billing catalog configuration error: %s", exc)
    return _error_response(
        request,
        status_code=503,
        code="billing_catalog_unavailable",
        message="Billing catalog is not configured correctly",
    )


async def handle_agent_config_validation_error(
    request: Request,
    exc: AgentConfigValidationError,
) -> JSONResponse:
    return _error_response(
        request,
        status_code=422,
        code="invalid_agent_config",
        message=str(exc),
        details=[{"field": issue.field, "reason": issue.reason} for issue in exc.details],
    )


async def handle_knowledge_documents_required_error(
    request: Request,
    exc: KnowledgeDocumentsRequiredError,
) -> JSONResponse:
    return _error_response(
        request,
        status_code=422,
        code="knowledge_documents_required",
        message=str(exc),
    )


def register_exception_handlers(app: FastAPI) -> None:
    from ai_seller_core.persistence.customer_service import CustomerCollectionError

    async def handle_customer_collection_error(request, exc):
        return _error_response(
            request,
            status_code=exc.status_code,
            code=exc.code,
            message=str(exc),
            details=[{"field": exc.field, "reason": str(exc)}] if exc.field else None,
            headers={"Cache-Control": "no-store"},
        )

    app.add_exception_handler(CustomerCollectionError, handle_customer_collection_error)
    from ai_seller_core.persistence.knowledge_service import (
        KnowledgeDocumentsProcessingError,
        KnowledgeSourceChangedError,
    )

    async def handle_knowledge_source_changed(request: Request, exc: KnowledgeSourceChangedError):
        return _error_response(
            request,
            status_code=409,
            code="knowledge_source_changed",
            message="Knowledge documents changed; request a new estimate",
        )

    app.add_exception_handler(KnowledgeSourceChangedError, handle_knowledge_source_changed)

    async def handle_knowledge_processing(request: Request, exc: KnowledgeDocumentsProcessingError):
        return _error_response(
            request,
            status_code=409,
            code="knowledge_documents_processing",
            message="Wait for document extraction before requesting an indexing estimate",
        )

    app.add_exception_handler(KnowledgeDocumentsProcessingError, handle_knowledge_processing)
    app.add_exception_handler(CatalogUploadError, handle_catalog_upload_error)
    app.add_exception_handler(StarletteHTTPException, handle_http_error)
    app.add_exception_handler(AgentTestChatApiError, handle_agent_test_chat_error)
    app.add_exception_handler(RequestValidationError, handle_request_validation_error)
    app.add_exception_handler(InvalidAccessToken, handle_unauthorized_error)
    app.add_exception_handler(UnknownIdentityError, handle_unauthorized_error)
    app.add_exception_handler(ActiveMembershipRequired, handle_forbidden_error)
    app.add_exception_handler(AuthorizationError, handle_forbidden_error)
    app.add_exception_handler(EntitlementAccessError, handle_entitlement_access_error)
    app.add_exception_handler(
        KnowledgeDocumentsRequiredError,
        handle_knowledge_documents_required_error,
    )
    app.add_exception_handler(PaymentWorkflowError, handle_payment_workflow_error)
    app.add_exception_handler(BillingPeriodNotFoundError, handle_billing_period_error)
    app.add_exception_handler(PaymentProviderNotConfiguredError, handle_payment_provider_error)
    app.add_exception_handler(BillingCatalogConfigurationError, handle_billing_catalog_error)
    app.add_exception_handler(LookupError, handle_not_found_error)
    app.add_exception_handler(IdentityConflictError, handle_conflict_error)
    app.add_exception_handler(MembershipError, handle_conflict_error)
    app.add_exception_handler(AgentAlreadyExistsError, handle_conflict_error)
    app.add_exception_handler(ProjectRestoreConflictError, handle_conflict_error)
    app.add_exception_handler(ProjectStateConflictError, handle_conflict_error)
    app.add_exception_handler(
        DialogSettingsRevisionConflictError,
        handle_dialog_settings_conflict_error,
    )
    app.add_exception_handler(
        DialogSettingsPreconditionError,
        handle_dialog_settings_precondition_error,
    )
    app.add_exception_handler(
        AgentDraftRevisionConflictError,
        handle_agent_draft_revision_conflict_error,
    )
    app.add_exception_handler(
        AgentDraftPreconditionError,
        handle_agent_draft_precondition_error,
    )
    app.add_exception_handler(
        IdempotencyConflictError,
        handle_idempotency_conflict_error,
    )
    app.add_exception_handler(
        AgentConfigValidationError,
        handle_agent_config_validation_error,
    )
    app.add_exception_handler(Exception, handle_unexpected_error)


async def handle_unexpected_error(request: Request, exc: Exception) -> JSONResponse:
    logger.error(
        "Unhandled API exception",
        exc_info=(type(exc), exc, exc.__traceback__),
    )
    return _error_response(
        request,
        status_code=500,
        code="internal_error",
        message="Internal server error",
    )


async def handle_catalog_upload_error(request: Request, exc: CatalogUploadError) -> JSONResponse:
    response = _error_response(
        request,
        status_code=exc.status,
        code=exc.code,
        message="Не удалось выполнить операцию с каталогом.",
    )
    if exc.status == 429:
        response.headers["Retry-After"] = "60"
    return response
