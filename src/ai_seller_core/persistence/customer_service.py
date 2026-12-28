"""Resolve project-scoped channel identities without matching personal data."""

from datetime import UTC, datetime
from hashlib import sha256
from uuid import uuid4

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.core.webhook_secrets import verify_webhook_secret
from ai_seller_core.dialog.session_service import open_or_resume_session
from ai_seller_core.dialog.settings import (
    BUYER_CONTEXT_TTL,
    BuyerContext,
    CollectionSettingsPatch,
    StoredCollectionSettings,
)
from ai_seller_core.persistence.catalog_models import (
    CustomerConsentVersion,
    CustomerContactCollection,
)
from ai_seller_core.persistence.entitlements_service import customer_capacity_limit
from ai_seller_core.persistence.models import (
    Account,
    AuditLog,
    Channel,
    Customer,
    CustomerIdentity,
    DialogSession,
    Project,
)
from ai_seller_core.persistence.session_lease import release_session_lease


class CustomerLimitExceeded(RuntimeError):
    code = "customer_limit_exceeded"

    def __init__(self) -> None:
        super().__init__("The project customer capacity has been reached")


class CustomerIdentityMismatch(ValueError):
    code = "customer_identity_mismatch"


def _require_transaction(db: AsyncSession) -> None:
    if not db.in_transaction():
        raise RuntimeError("Customer resolution requires an active transaction")


async def _find_customer(
    db: AsyncSession, *, project_id: str, channel_type: str, external_user_id: str
) -> Customer | None:
    return await db.scalar(
        select(Customer)
        .join(
            CustomerIdentity,
            (CustomerIdentity.project_id == Customer.project_id)
            & (CustomerIdentity.customer_id == Customer.id),
        )
        .where(
            CustomerIdentity.project_id == project_id,
            CustomerIdentity.channel_type == channel_type,
            CustomerIdentity.external_user_id == external_user_id,
        )
    )


async def resolve_customer_identity(
    db: AsyncSession, *, project_id: str, channel_type: str, external_user_id: str
) -> Customer:
    """Return the stable card; the caller owns commit and rollback."""
    _require_transaction(db)
    if (
        not channel_type
        or len(channel_type) > 50
        or not external_user_id
        or len(external_user_id) > 255
    ):
        raise ValueError("Invalid channel identity")
    customer = await _find_customer(
        db, project_id=project_id, channel_type=channel_type, external_user_id=external_user_id
    )
    if customer is not None:
        return customer

    # Lock an existing parent, including when there are no customer rows yet.
    # Reload JSON settings after waiting so another creator's revision is retained.
    project = await db.scalar(
        select(Project)
        .where(Project.id == project_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if project is None:
        raise LookupError("Customer project does not exist")
    customer = await _find_customer(
        db, project_id=project_id, channel_type=channel_type, external_user_id=external_user_id
    )
    if customer is not None:
        return customer
    used = await db.scalar(
        select(func.count()).select_from(Customer).where(Customer.project_id == project_id)
    )
    if int(used or 0) >= customer_capacity_limit():
        raise CustomerLimitExceeded()

    customer = Customer(project_id=project_id, profile={}, consent_status="pending")
    db.add(customer)
    await db.flush()
    db.add(
        CustomerIdentity(
            project_id=project_id,
            customer_id=customer.id,
            channel_type=channel_type,
            external_user_id=external_user_id,
            verification_status="unverified",
        )
    )
    settings = dict(project.settings or {})
    capacity = dict(settings.get("customer_capacity") or {})
    revision = capacity.get("revision", 1)
    if not isinstance(revision, int) or isinstance(revision, bool) or revision < 1:
        raise ValueError("Invalid customer capacity revision")
    capacity["revision"] = revision + 1
    settings["customer_capacity"] = capacity
    project.settings = settings
    await db.flush()
    return customer


async def resolve_inbound_customer(
    db: AsyncSession,
    *,
    project_id: str,
    channel_id: str,
    external_customer_id: str,
    external_chat_id: str,
) -> Customer:
    """Resolve the authenticated MAX sender, independently of its chat destination."""
    _require_transaction(db)
    channel = await db.scalar(
        select(Channel).where(Channel.project_id == project_id, Channel.channel_id == channel_id)
    )
    if channel is None:
        raise LookupError("Customer channel does not exist")
    provider, separator, sender = external_customer_id.partition(":")
    if (
        channel.provider != "max"
        or provider != channel.provider
        or separator != ":"
        or len(external_customer_id) > 100
        or not external_chat_id.startswith("max:")
        or len(external_chat_id) > 200
        or not sender.isascii()
        or not sender.isdecimal()
        or int(sender) <= 0
    ):
        raise CustomerIdentityMismatch("Invalid authenticated channel sender")
    existing_dialog = await db.scalar(
        select(DialogSession).where(
            DialogSession.project_id == project_id,
            DialogSession.channel_id == channel_id,
            DialogSession.external_chat_id == external_chat_id,
        )
    )
    if existing_dialog is not None and existing_dialog.customer_id != external_customer_id:
        raise CustomerIdentityMismatch("Dialog belongs to a different authenticated sender")
    return await resolve_customer_identity(
        db, project_id=project_id, channel_type=provider, external_user_id=sender
    )


def bind_session_customer(
    session: DialogSession, *, customer: Customer, external_customer_id: str
) -> None:
    """Preserve both the transport ID and a previously established card binding."""
    if (
        session.project_id != customer.project_id
        or session.customer_id != external_customer_id
        or session.customer_record_id not in (None, customer.id)
    ):
        raise CustomerIdentityMismatch(
            "Dialog customer binding does not match the authenticated sender"
        )
    session.customer_record_id = customer.id


class CustomerCollectionError(Exception):
    def __init__(self, status_code: int, code: str, message: str) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code


async def collection_settings(db: AsyncSession, project: Project) -> StoredCollectionSettings:
    _require_transaction(db)
    data = dict((project.settings or {}).get("customer_collection") or {})
    version = data.get("consent_version")
    consent = await db.get(CustomerConsentVersion, (project.id, version)) if version else None
    data["consent_version"] = consent.version if consent else None
    data["consent_text"] = consent.text if consent else None
    return StoredCollectionSettings.model_validate(data)


async def update_collection_settings(
    db: AsyncSession,
    *,
    project: Project,
    actor_id: str,
    patch: CollectionSettingsPatch,
    expected_revision: int,
) -> StoredCollectionSettings:
    _require_transaction(db)
    project = await db.scalar(
        select(Project)
        .where(Project.id == project.id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    current = await collection_settings(db, project)
    if expected_revision != current.revision:
        raise CustomerCollectionError(
            409, "customer_collection_settings_revision_conflict", "Settings revision is stale"
        )
    data = current.model_dump()
    if "phone_default_region" in patch.model_fields_set:
        data["phone_default_region"] = patch.phone_default_region
    if patch.consent is not None:
        consent = await db.get(CustomerConsentVersion, (project.id, patch.consent.version))
        if consent is not None and consent.text != patch.consent.text:
            raise CustomerCollectionError(
                409, "customer_consent_version_conflict", "Consent version is immutable"
            )
        if consent is None:
            db.add(
                CustomerConsentVersion(
                    project_id=project.id, version=patch.consent.version, text=patch.consent.text
                )
            )
        data.update(consent_version=patch.consent.version, consent_text=patch.consent.text)
    if data == current.model_dump():
        return current
    data["revision"] = current.revision + 1
    updated = StoredCollectionSettings.model_validate(data)
    project.settings = {
        **(project.settings or {}),
        "customer_collection": updated.model_dump(exclude={"consent_text"}),
    }
    db.add(
        AuditLog(
            account_id=project.account_id,
            project_id=project.id,
            actor_id=actor_id,
            action="project.customer_collection_settings.updated",
            entity_type="project",
            entity_id=project.id,
            diff={"revision": str(updated.revision)},
        )
    )
    await db.flush()
    return updated


async def authenticate_website_channel(
    db: AsyncSession, *, project_id: str, channel_id: str, secret: str | None
) -> tuple[Project, Channel]:
    _require_transaction(db)
    channel = await db.get(Channel, (project_id, channel_id))
    if (
        not secret
        or len(secret) > 1024
        or channel is None
        or channel.provider != "website"
        or not channel.webhook_secret_hash
        or not verify_webhook_secret(secret, channel.webhook_secret_hash)
    ):
        raise CustomerCollectionError(
            401, "invalid_channel_credential", "Invalid channel credential"
        )
    project = await db.scalar(
        select(Project)
        .where(Project.id == project_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    await _available_project(db, project)
    return project, channel


async def _available_project(db: AsyncSession, project: Project | None) -> None:
    account = await db.get(Account, project.account_id) if project else None
    if (
        project is None
        or project.status != "active"
        or account is None
        or account.status != "active"
    ):
        raise CustomerCollectionError(403, "project_unavailable", "Project is unavailable")


def website_identity(channel_id: str, sender: str) -> str:
    # Website visitor IDs are local to the configured connection, unlike MAX IDs.
    return f"{channel_id}:{sha256(sender.encode('utf-8')).hexdigest()}"


async def issue_collection_context(
    db: AsyncSession,
    *,
    project: Project,
    channel: Channel,
    external_user_id: str,
    external_chat_id: str,
) -> dict[str, object]:
    """Called only after channel authentication, while holding the project lock."""
    _require_transaction(db)
    settings = await collection_settings(db, project)
    if not settings.configured:
        raise CustomerCollectionError(
            409, "customer_collection_not_configured", "Contact form consent is not configured"
        )
    sender = website_identity(channel.channel_id, external_user_id)
    try:
        customer = await resolve_customer_identity(
            db, project_id=project.id, channel_type="website", external_user_id=sender
        )
    except CustomerLimitExceeded:
        raise CustomerCollectionError(
            409, "customer_limit_exceeded", "The project customer capacity has been reached"
        ) from None
    identity = await db.scalar(
        select(CustomerIdentity).where(
            CustomerIdentity.project_id == project.id,
            CustomerIdentity.channel_type == "website",
            CustomerIdentity.external_user_id == sender,
        )
    )
    transport_id = f"website:{identity.id}"
    if identity.customer_id != customer.id:
        raise CustomerCollectionError(
            409, "customer_identity_mismatch", "Identity is bound to another customer"
        )
    dialog = await db.scalar(
        select(DialogSession)
        .where(
            DialogSession.project_id == project.id,
            DialogSession.channel_id == channel.channel_id,
            DialogSession.external_chat_id == external_chat_id,
        )
        .with_for_update()
    )
    if dialog is not None and (
        dialog.customer_id != transport_id or dialog.customer_record_id not in (None, customer.id)
    ):
        raise CustomerCollectionError(
            409, "customer_identity_mismatch", "Chat is bound to another sender"
        )
    if dialog is None:
        try:
            opened = await open_or_resume_session(
                db,
                project_id=project.id,
                channel_id=channel.channel_id,
                customer_id=transport_id,
                external_chat_id=external_chat_id,
                worker_id=f"customer-context:{uuid4()}",
                lease_seconds=30,
            )
        except (LookupError, RuntimeError):
            raise CustomerCollectionError(
                409, "customer_dialog_unavailable", "An active chat agent is required"
            ) from None
        if opened is None:
            raise CustomerCollectionError(409, "customer_dialog_busy", "Chat is busy")
        dialog = await db.get(DialogSession, opened.session_id)
        await release_session_lease(db, lease=opened.lease)
    bind_session_customer(dialog, customer=customer, external_customer_id=transport_id)
    record = await db.scalar(
        select(CustomerContactCollection)
        .where(
            CustomerContactCollection.project_id == project.id,
            CustomerContactCollection.identity_id == identity.id,
        )
        .order_by(CustomerContactCollection.created_at.desc())
        .limit(1)
        .with_for_update()
    )
    expires_at = datetime.now(UTC).replace(microsecond=0) + BUYER_CONTEXT_TTL
    if record is None:
        record = CustomerContactCollection(
            project_id=project.id,
            customer_id=customer.id,
            identity_id=identity.id,
            channel_id=channel.channel_id,
            session_id=dialog.id,
            dialog_generation=dialog.reopen_count,
            schema_revision=settings.revision,
            consent_version=settings.consent_version,
            context_nonce=str(uuid4()),
            context_expires_at=expires_at,
        )
        db.add(record)
    else:
        # Refresh the capability, never the draft or the closed dialog's lifecycle.
        record.channel_id = channel.channel_id
        record.session_id = dialog.id
        record.dialog_generation = dialog.reopen_count
        if record.status != "completed":
            if record.schema_revision != settings.revision:
                record.revision += 1
            record.schema_version = settings.schema_version
            record.schema_revision = settings.revision
            record.consent_version = settings.consent_version
        record.context_nonce = str(uuid4())
        record.context_expires_at = expires_at
    await db.flush()
    context = BuyerContext(
        account_id=project.account_id,
        project_id=project.id,
        channel_id=channel.channel_id,
        external_chat_id=external_chat_id,
        external_user_id=external_user_id,
        customer_id=customer.id,
        collection_id=record.id,
        identity_id=identity.id,
        session_id=dialog.id,
        schema_revision=record.schema_revision,
        dialog_generation=dialog.reopen_count,
        jti=record.context_nonce,
    )
    # Only IDs and expiry enter the idempotency receipt. Never persist a bearer token.
    return {"context": context.model_dump(), "expires_at": expires_at.isoformat()}


async def load_buyer_collection(
    db: AsyncSession,
    context: BuyerContext,
) -> tuple[CustomerContactCollection, StoredCollectionSettings]:
    _require_transaction(db)
    project = await db.get(Project, context.project_id)
    await _available_project(db, project)
    record = await db.get(CustomerContactCollection, context.collection_id)
    identity = await db.get(CustomerIdentity, context.identity_id)
    dialog = await db.get(DialogSession, context.session_id)
    channel = await db.get(Channel, (context.project_id, context.channel_id))
    if (
        project.account_id != context.account_id
        or record is None
        or identity is None
        or dialog is None
        or channel is None
        or channel.provider != "website"
        or record.project_id != context.project_id
        or record.customer_id != context.customer_id
        or record.identity_id != identity.id
        or identity.project_id != context.project_id
        or identity.customer_id != context.customer_id
        or identity.channel_type != "website"
        or identity.external_user_id
        != website_identity(context.channel_id, context.external_user_id)
        or record.session_id != dialog.id
        or record.channel_id != context.channel_id
        or dialog.project_id != context.project_id
        or dialog.channel_id != context.channel_id
        or dialog.external_chat_id != context.external_chat_id
        or dialog.customer_id != f"website:{identity.id}"
        or dialog.customer_record_id != context.customer_id
        or record.dialog_generation != context.dialog_generation
        or dialog.reopen_count != context.dialog_generation
        or record.context_nonce != context.jti
        or record.context_expires_at <= datetime.now(UTC)
        or record.schema_version != context.schema_version
        or record.schema_revision != context.schema_revision
    ):
        raise CustomerCollectionError(
            401, "invalid_buyer_context", "Buyer context is no longer valid"
        )
    settings = await collection_settings(db, project)
    if not settings.configured:
        raise CustomerCollectionError(
            409, "customer_collection_not_configured", "Contact form consent is not configured"
        )
    if record.status != "completed" and settings.revision != context.schema_revision:
        raise CustomerCollectionError(
            409, "customer_collection_schema_changed", "Refresh the buyer context for this form"
        )
    # Completed forms retain their accepted consent edition after an unrelated PATCH.
    if record.status == "completed":
        consent = await db.get(CustomerConsentVersion, (project.id, record.consent_version))
        settings = settings.model_copy(
            update={
                "revision": record.schema_revision,
                "consent_version": consent.version,
                "consent_text": consent.text,
            }
        )
    return record, settings
