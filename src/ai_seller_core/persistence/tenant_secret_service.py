import json
from collections.abc import Mapping
from uuid import uuid4

from sqlalchemy import func
from sqlalchemy.dialects.postgresql import insert
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.core.secret_store import decrypt_secret, encrypt_secret
from ai_seller_core.persistence.models import TenantSecret


def build_tenant_secret_context(*, account_id: str, provider: str, name: str) -> str:
    return f"tenant:{account_id}:{provider}:{name}"


async def upsert_tenant_secret(
    session: AsyncSession,
    *,
    account_id: str,
    provider: str,
    name: str,
    value: str,
    value_format: str = "scalar",
) -> TenantSecret:
    if not session.in_transaction():
        raise RuntimeError("Tenant secret writes require an active transaction")
    if value_format not in {"json", "scalar"}:
        raise ValueError("Unsupported tenant secret format")

    context = build_tenant_secret_context(
        account_id=account_id,
        provider=provider,
        name=name,
    )
    encrypted_value = encrypt_secret(value, context=context)
    statement = (
        insert(TenantSecret)
        .values(
            id=str(uuid4()),
            account_id=account_id,
            provider=provider,
            name=name,
            encrypted_value=encrypted_value,
            encryption_context=context,
            value_format=value_format,
            updated_at=func.now(),
        )
        .on_conflict_do_update(
            constraint="uq_tenant_secrets_account_provider_name",
            set_={
                "encrypted_value": encrypted_value,
                "encryption_context": context,
                "value_format": value_format,
                "updated_at": func.now(),
            },
        )
        .returning(TenantSecret)
    )
    secret = await session.scalar(statement)
    if secret is None:
        raise RuntimeError("Tenant secret could not be saved")
    return secret


def encode_secret_values(values: Mapping[str, str]) -> str:
    return json.dumps(dict(values), ensure_ascii=True, separators=(",", ":"), sort_keys=True)


def decrypt_tenant_secret(secret: TenantSecret) -> str:
    return decrypt_secret(secret.encrypted_value, context=secret.encryption_context)


def decode_tenant_secret_values(secret: TenantSecret) -> dict[str, str]:
    plaintext = decrypt_tenant_secret(secret)
    if secret.value_format == "scalar":
        return {"value": plaintext}
    try:
        decoded = json.loads(plaintext)
    except json.JSONDecodeError as exc:
        raise ValueError("Stored tenant secret has invalid JSON") from exc
    if not isinstance(decoded, dict) or any(
        not isinstance(key, str) or not isinstance(value, str)
        for key, value in decoded.items()
    ):
        raise ValueError("Stored tenant secret must contain string values")
    return decoded
