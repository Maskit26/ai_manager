import json
import re
from collections.abc import Mapping
from typing import Any

from sqlalchemy import Text
from sqlalchemy.dialects.postgresql import JSONB
from sqlalchemy.types import TypeDecorator

from ai_seller_core.core.redaction import redact_personal_data

_SECRET_KEY_NAMES = {
    "access-token",
    "api-key",
    "authorization",
    "credential",
    "password",
    "passwd",
    "private-key",
    "refresh-token",
    "secret",
    "token",
}
_SECRET_ASSIGNMENT = re.compile(
    r"(?i)\b(api[_-]?key|access[_-]?token|refresh[_-]?token|token|password|"
    r"passwd|secret|credential|private[_-]?key)\b"
    r"(\s*[:=]\s*)(['\"]?)([^'\"\s,;&]+)"
)
_AUTHORIZATION_ASSIGNMENT = re.compile(
    r"(?i)\b(authorization)\b(\s*[:=]\s*)(['\"]?)(?:Bearer\s+)?([^'\";,]+)"
)
_SECRET_QUERY = re.compile(
    r"(?i)([?&](?:api[_-]?key|access[_-]?token|refresh[_-]?token|token|"
    r"password|secret|authorization)=)[^&\s]+"
)
_BEARER_TOKEN = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/-]+=*")
_URL_PASSWORD = re.compile(r"(://[^:/\s]+:)[^@/\s]+@")
_PERSONAL_KEYS = {
    "address",
    "e-mail",
    "email",
    "email-address",
    "mobile",
    "phone",
    "phone-number",
    "telephone",
}

# These are backend-owned data namespaces, not patterns for detecting people's
# names. Drop the whole source, including future/custom form fields, at AI sinks.
_CUSTOMER_PRIVATE_SCOPES = frozenset(
    {
        "customer",
        "customer_profile",
        "profile",
        "customer_identity",
        "customer_identities",
        "customer_collection",
        "contact_collection",
        "customer_form",
        "contact_form",
        "accepted_values",
        "form_values",
        "form_data",
        "buyer_context",
        "buyer_snapshot",
    }
)
_CUSTOMER_PRIVATE_SOURCES = frozenset(
    {
        "customer_collection",
        "customer_profile",
        "customer_form",
        "contact_form",
        "contact_collection",
    }
)
_CUSTOMER_PROTECTED_FIELDS = _CUSTOMER_PRIVATE_SCOPES | frozenset(
    {
        "name",
        "full_name",
        "first_name",
        "last_name",
        "phone",
        "email",
        "customer_name",
        "customer_phone",
        "customer_email",
        "contact_name",
        "contact_phone",
        "contact_email",
        "consent",
        "consent_status",
        "consent_version",
        "consent_given",
        "consent_accepted_at",
        "consent_action_ref",
        "verification_status",
        "verified_at",
        "verification_source",
        "contact_value",
        "customer_confirmed",
        "customer_collection_ready",
        "customer_collection_skipped",
        "skipped_at",
        "skip_form",
        "form_completed",
        "collection_completed",
        "active_collection_id",
        "customer_record_id",
        "identity_id",
        "collection_id",
        "lead_confirmation",
        "local_confirmation",
        "context_nonce",
        "context_expires_at",
    }
)


def _customer_field_parts(key: str) -> tuple[str, ...]:
    normalized = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "_", key).casefold().replace("-", "_")
    return tuple(part for part in re.split(r"[.\[\]]+", normalized) if part)


def is_protected_customer_field(key: str) -> bool:
    """Reserved storage/control paths cannot be model-owned extraction fields."""
    return any(part in _CUSTOMER_PROTECTED_FIELDS for part in _customer_field_parts(key))


def is_customer_collection_data(value: object) -> bool:
    if not isinstance(value, Mapping):
        return False
    origin = value.get("source", value.get("origin"))
    if isinstance(origin, str) and origin in _CUSTOMER_PRIVATE_SOURCES:
        return True
    # A raw completed profile is also private if a caller omitted its envelope.
    return {"name", "phone", "email"}.issubset({str(key).casefold() for key in value})


def project_ai_data(value: Any) -> Any:
    """An AI-only projection; never use this to store or serialize the owner profile."""
    if isinstance(value, Mapping):
        if is_customer_collection_data(value):
            return {}
        return {
            str(key): project_ai_data(item)
            for key, item in value.items()
            if not any(part in _CUSTOMER_PRIVATE_SCOPES for part in _customer_field_parts(str(key)))
            and not (
                is_protected_customer_field(str(key))
                and str(key).casefold() not in {"name", "phone", "email"}
            )
        }
    if isinstance(value, (list, tuple)):
        return [project_ai_data(item) for item in value if not is_customer_collection_data(item)]
    if isinstance(value, str):
        decoded = _structured_ai_text(value)
        if decoded is not None:
            safe = project_ai_data(decoded)
            if safe != decoded:
                return json.dumps(safe, ensure_ascii=False, separators=(",", ":"))
    return value


def _structured_ai_text(value: str) -> object | None:
    if not value.lstrip().startswith(("{", "[")):
        return None
    try:
        decoded = json.loads(value)
    except (ValueError, RecursionError):
        return None
    return decoded if isinstance(decoded, (dict, list)) else None


def _has_customer_origin(value: object) -> bool:
    if is_customer_collection_data(value):
        return True
    if isinstance(value, Mapping):
        return any(
            any(part in _CUSTOMER_PRIVATE_SCOPES for part in _customer_field_parts(str(key)))
            or _has_customer_origin(item)
            for key, item in value.items()
        )
    if isinstance(value, (list, tuple)):
        return any(_has_customer_origin(item) for item in value)
    if isinstance(value, str):
        decoded = _structured_ai_text(value)
        return decoded is not None and _has_customer_origin(decoded)
    return False


def project_ai_variables(
    variables: Mapping[str, object], *, allowed_keys: set[str] | None = None
) -> dict[str, object]:
    return {
        key: project_ai_data(value)
        for key, value in variables.items()
        if not is_protected_customer_field(key)
        and (allowed_keys is None or key in allowed_keys)
        and not is_customer_collection_data(value)
    }


def project_ai_history(history: Any) -> list[dict[str, object]]:
    """Remove service turns before tracing, summaries and token counting."""
    projected = []
    for message in history:
        if not isinstance(message, Mapping):
            raise ValueError("Dialog history must contain message objects")
        if _has_customer_origin(message) or _has_server_business_history(message):
            continue
        projected.append(project_ai_data(message))
    return projected


def contains_protected_customer_data(value: object) -> bool:
    if is_customer_collection_data(value):
        return True
    if isinstance(value, Mapping):
        return any(
            is_protected_customer_field(str(key)) or contains_protected_customer_data(item)
            for key, item in value.items()
        )
    if isinstance(value, (list, tuple)):
        return any(contains_protected_customer_data(item) for item in value)
    if isinstance(value, str):
        decoded = _structured_ai_text(value)
        return decoded is not None and contains_protected_customer_data(decoded)
    return False


def _is_sensitive_key(key: str) -> bool:
    normalized_key = re.sub(r"(?<=[a-z0-9])(?=[A-Z])", "-", key).casefold()
    normalized_key = re.sub(r"[_\s]+", "-", normalized_key)
    if normalized_key in _SECRET_KEY_NAMES:
        return True
    return any(
        normalized_key.endswith(f"-{secret_name}")
        for secret_name in _SECRET_KEY_NAMES
        if secret_name not in {"authorization", "credential"}
    )


def redact_sensitive_data(
    value: Any,
    *,
    mask_personal_data: bool = False,
    preserve_commercial_numbers: bool = False,
    _path: tuple = (),
) -> Any:
    if isinstance(value, Mapping):
        # Only backend card fields qualify. A supplier's attributes.price must not
        # bypass phone masking by borrowing a commercial field name.
        commercial_context = _path in ((), ("content",)) or (
            len(_path) >= 2
            and _path[-2] == "products"
            and isinstance(_path[-1], int)
            and _path[:-2] in ((), ("content",))
        )
        return {
            str(key): (
                "[REDACTED]"
                if _is_sensitive_key(str(key))
                or (mask_personal_data and str(key).casefold().replace("_", "-") in _PERSONAL_KEYS)
                else item
                if preserve_commercial_numbers
                and commercial_context
                and str(key)
                in {
                    "price",
                    "old_price",
                    "stock",
                    "min_order_quantity",
                    "package_multiple",
                }
                and isinstance(item, str)
                and re.fullmatch(r"[0-9]+(?:\.[0-9]{1,4})?", item)
                else redact_sensitive_data(
                    item,
                    mask_personal_data=mask_personal_data,
                    preserve_commercial_numbers=preserve_commercial_numbers,
                    _path=(*_path, str(key)),
                )
            )
            for key, item in value.items()
        }
    if isinstance(value, (list, tuple)):
        return [
            redact_sensitive_data(
                item,
                mask_personal_data=mask_personal_data,
                preserve_commercial_numbers=preserve_commercial_numbers,
                _path=(*_path, index),
            )
            for index, item in enumerate(value)
        ]
    if isinstance(value, str):
        value = _SECRET_ASSIGNMENT.sub(r"\1\2[REDACTED]", value)
        value = _AUTHORIZATION_ASSIGNMENT.sub(r"\1\2[REDACTED]", value)
        value = _SECRET_QUERY.sub(r"\1[REDACTED]", value)
        value = _BEARER_TOKEN.sub("Bearer [REDACTED]", value)
        value = _URL_PASSWORD.sub(r"\1[REDACTED]@", value)
        if mask_personal_data:
            value = redact_personal_data(value)
        return value
    return value


class RedactedJSONB(TypeDecorator[Any]):
    impl = JSONB
    cache_ok = True

    def process_bind_param(self, value: Any, dialect: Any) -> Any:
        return redact_sensitive_data(value)


class RedactedText(TypeDecorator[str]):
    impl = Text
    cache_ok = True

    def process_bind_param(self, value: str | None, dialect: Any) -> str | None:
        return redact_sensitive_data(value) if value is not None else None


class PrivacyRedactedText(RedactedText):
    cache_ok = True

    def process_bind_param(self, value: str | None, dialect: Any) -> str | None:
        return redact_sensitive_data(value, mask_personal_data=True) if value is not None else None


class PrivacyRedactedJSONB(RedactedJSONB):
    cache_ok = True

    def process_bind_param(self, value: Any, dialect: Any) -> Any:
        return redact_sensitive_data(value, mask_personal_data=True)


def _has_server_business_history(value):
    if isinstance(value, Mapping):
        if isinstance(value.get("source"), str) and value["source"] in {
            "business_options",
            "lead_confirmation",
            "lead_preview",
            "lead_confirmation_answer",
            "lead_confirmation_result",
        }:
            return True
        return any(_has_server_business_history(item) for item in value.values())
    if isinstance(value, (list, tuple)):
        return any(_has_server_business_history(item) for item in value)
    if isinstance(value, str):
        decoded = _structured_ai_text(value)
        return decoded is not None and _has_server_business_history(decoded)
    return False
