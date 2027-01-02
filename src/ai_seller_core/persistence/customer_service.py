"""Resolve project-scoped channel identities without matching personal data."""

import hmac
import json
import re
import unicodedata
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from functools import wraps
from hashlib import sha256
from uuid import uuid4

import phonenumbers
from email_validator import EmailNotValidError, validate_email
from sqlalchemy import case, func, or_, select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.core.webhook_secrets import verify_webhook_secret
from ai_seller_core.dialog.session_service import open_or_resume_session
from ai_seller_core.dialog.settings import (
    BUYER_CONTEXT_TTL,
    QUESTIONS,
    BuyerContext,
    CollectionSettingsPatch,
    StoredCollectionSettings,
)
from ai_seller_core.persistence.access_policy import (
    Principal,
    ProjectPermission,
    can_access_project,
    require_scopes,
)
from ai_seller_core.persistence.application_models import Lead, LeadItem
from ai_seller_core.persistence.authorization_service import (
    require_dialog_access,
    require_project_belongs_to_account,
    visible_dialog_ids,
)
from ai_seller_core.persistence.billing_models import CustomerCapacityPurchase
from ai_seller_core.persistence.billing_service import (
    InsufficientDancoinError,
    OutstandingDancoinDebtError,
    spend_dancoin,
)
from ai_seller_core.persistence.catalog_models import (
    CustomerConsentVersion,
    CustomerContactCollection,
)
from ai_seller_core.persistence.entitlements_service import effective_customer_capacity_limit
from ai_seller_core.persistence.idempotency_service import execute_idempotently
from ai_seller_core.persistence.models import (
    Account,
    AuditLog,
    Channel,
    ChatMessage,
    Customer,
    CustomerIdentity,
    DialogSession,
    DomainEvent,
    InboxEvent,
    Product,
    Project,
)
from ai_seller_core.persistence.safe_json import redact_sensitive_data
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
    if int(used or 0) >= await effective_customer_capacity_limit(db, project_id=project_id):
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
    """Resolve a channel sender; website input requires an issued server context."""
    _require_transaction(db)
    channel = await db.scalar(
        select(Channel).where(Channel.project_id == project_id, Channel.channel_id == channel_id)
    )
    if channel is None:
        raise LookupError("Customer channel does not exist")
    provider, separator, sender = external_customer_id.partition(":")
    if channel.provider == "website":
        await db.scalar(select(Project).where(Project.id == project_id).with_for_update())
        customer = await db.scalar(
            select(Customer)
            .join(
                CustomerIdentity,
                (
                    (CustomerIdentity.project_id == Customer.project_id)
                    & (CustomerIdentity.customer_id == Customer.id)
                ),
            )
            .join(
                DialogSession,
                (
                    (DialogSession.project_id == Customer.project_id)
                    & (DialogSession.customer_record_id == Customer.id)
                ),
            )
            .where(
                Customer.project_id == project_id,
                CustomerIdentity.id == sender,
                CustomerIdentity.channel_type == "website",
                DialogSession.channel_id == channel_id,
                DialogSession.external_chat_id == external_chat_id,
                DialogSession.customer_id == external_customer_id,
            )
        )
        if provider != "website" or customer is None:
            raise CustomerIdentityMismatch("Invalid authenticated website identity")
        return customer
    if (
        provider != channel.provider
        or separator != ":"
        or len(external_customer_id) > 100
        or not sender
        or any(unicodedata.category(char).startswith("C") for char in sender)
        or not external_chat_id
        or len(external_chat_id) > 200
        or channel.provider == "max"
        and (
            not external_chat_id.startswith("max:")
            or not sender.isascii()
            or not sender.isdecimal()
            or int(sender) <= 0
        )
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
    def __init__(
        self, status_code: int, code: str, message: str, *, field: str | None = None
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.field = field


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
            phone_default_region=settings.phone_default_region,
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
            record.phone_default_region = settings.phone_default_region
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
    *,
    for_update: bool = False,
) -> tuple[CustomerContactCollection, StoredCollectionSettings]:
    _require_transaction(db)
    if for_update:
        project = await db.scalar(
            select(Project)
            .where(Project.id == context.project_id)
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        await db.scalar(
            select(DialogSession)
            .where(
                DialogSession.id == context.session_id,
                DialogSession.project_id == context.project_id,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
        await db.scalar(
            select(CustomerContactCollection)
            .where(
                CustomerContactCollection.id == context.collection_id,
                CustomerContactCollection.project_id == context.project_id,
            )
            .with_for_update()
            .execution_options(populate_existing=True)
        )
    else:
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
                "phone_default_region": record.phone_default_region,
            }
        )
    return record, settings


def _contact_error(field: str, message: str) -> CustomerCollectionError:
    return CustomerCollectionError(422, "validation_error", message, field=field)


def normalize_customer_name(value: object) -> str:
    if not isinstance(value, str) or len(value) > 1024:
        raise _contact_error("name", "Укажите имя длиной от 1 до 160 символов.")
    if any(unicodedata.category(c) in {"Cc", "Cf", "Cs"} for c in value):
        raise _contact_error("name", "Имя не должно содержать управляющие символы.")
    normalized = value.strip()
    if not 1 <= len(normalized) <= 160:
        raise _contact_error("name", "Укажите имя длиной от 1 до 160 символов.")
    return normalized


def normalize_customer_phone(value: object, region: str | None) -> str:
    if (
        not isinstance(value, str)
        or not 1 <= len(value) <= 64
        or re.fullmatch(r"[+0-9 ()-]+", value) is None
    ):
        raise _contact_error(
            "phone", "Укажите корректный номер: цифры, начальный +, пробелы, скобки и дефис."
        )
    value = value.strip()
    if re.fullmatch(r"\+?[0-9 ()-]+", value) is None or (
        not value.startswith("+") and region is None
    ):
        raise _contact_error("phone", "Укажите номер с кодом страны или настроенным регионом.")
    try:
        number = phonenumbers.parse(value, region)
        if not phonenumbers.is_valid_number(number):
            raise ValueError()
        return phonenumbers.format_number(number, phonenumbers.PhoneNumberFormat.E164)
    except (phonenumbers.NumberParseException, ValueError):
        raise _contact_error(
            "phone", "Укажите действительный номер телефона с кодом страны."
        ) from None


def normalize_customer_email(value: object) -> str | None:
    if value is None:
        return None
    if not isinstance(value, str) or len(value) > 254:
        raise _contact_error("email", "Укажите корректный email длиной не более 254 символов.")
    value = value.strip()
    if not value:
        return None
    try:
        return validate_email(value, check_deliverability=False).normalized
    except EmailNotValidError:
        raise _contact_error(
            "email", "Укажите email целиком: имя@домен с доменной зоной."
        ) from None


def _collection_callback_action(value: object, actions: dict[str, str]) -> str | None:
    # Callback nonces are ASCII UUID hex, while arbitrary input may be Unicode.
    if not isinstance(value, str) or not value.isascii():
        return None
    for action, token in actions.items():
        if isinstance(token, str) and token.isascii() and hmac.compare_digest(value, token):
            return action
    return None


def _contact_values(values: dict[str, object], region: str | None) -> dict[str, object]:
    return {
        "name": normalize_customer_name(values.get("name")),
        "phone": normalize_customer_phone(values.get("phone"), region),
        "email": normalize_customer_email(values.get("email")),
    }


def collection_receipt(record: CustomerContactCollection) -> dict[str, object]:
    return {
        "collection_id": record.id,
        "status": record.status,
        "next_field": record.next_field,
        "revision": record.revision,
    }


def _collection_scope(record: CustomerContactCollection, actor: str) -> str:
    binding = f"{record.project_id}:{record.customer_id}:{record.identity_id}:{record.channel_id}"
    return f"customer:{actor}:{sha256(binding.encode()).hexdigest()}"


def _collection_revision(record: CustomerContactCollection, expected: int) -> None:
    if expected != record.revision:
        raise CustomerCollectionError(
            409, "customer_collection_revision_conflict", "Collection revision is stale"
        )


async def _flush_contact_collection(db: AsyncSession) -> None:
    try:
        await db.flush()
    except SQLAlchemyError:
        # Never pass SQL parameters / driver row details with contact values to logs.
        raise CustomerCollectionError(
            500, "customer_collection_storage_error", "Unable to save the contact form"
        ) from None


async def _complete_contact_collection(
    db: AsyncSession,
    record: CustomerContactCollection,
    values: dict[str, object],
    *,
    action_ref: str,
    source: str,
) -> None:
    customer = await db.scalar(
        select(Customer)
        .where(Customer.project_id == record.project_id, Customer.id == record.customer_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if customer is None:
        raise CustomerCollectionError(404, "customer_not_found", "Customer not found")
    previous = dict(customer.profile or {})
    now = datetime.now(UTC)
    record.status = "completed"
    record.skipped_at = None
    record.next_field = None
    record.accepted_values = {}
    record.consent_accepted_at = now
    record.consent_action_ref = action_ref
    record.completed_at = now
    record.revision += 1
    # The pointer guard must see the completed row within this same transaction.
    await _flush_contact_collection(db)
    customer.profile = {**previous, **values}
    customer.consent_status = "accepted"
    customer.consent_version = record.consent_version
    customer.active_collection_id = record.id
    customer.revision += 1
    if any(previous.get(k) != values[k] for k in ("phone", "email")):
        identities = (
            await db.scalars(
                select(CustomerIdentity)
                .where(
                    CustomerIdentity.project_id == record.project_id,
                    CustomerIdentity.customer_id == customer.id,
                )
                .with_for_update()
            )
        ).all()
        current_contacts = {values["phone"], values["email"]} - {None}
        for identity in identities:
            if identity.contact_value not in current_contacts:
                identity.verification_status = "unverified"
                identity.verified_at = None
                identity.verification_source = None
                identity.contact_value = None
    project = await db.get(Project, record.project_id)
    db.add(
        AuditLog(
            account_id=project.account_id,
            project_id=record.project_id,
            actor_id=None,
            system_actor="customer_collection",
            action="customer.collection.completed",
            entity_type="customer",
            entity_id=customer.id,
            diff={"collection_id": record.id, "revision": str(customer.revision), "source": source},
        )
    )
    await _flush_contact_collection(db)
    dialog = await db.get(DialogSession, record.session_id)
    if dialog is not None and dialog.reopen_count == record.dialog_generation:
        await enqueue_customer_pending_event(db, dialog=dialog)


def _private_contact_storage(function):
    @wraps(function)
    async def guarded(*args, **kwargs):
        try:
            return await function(*args, **kwargs)
        except SQLAlchemyError:
            raise CustomerCollectionError(
                500, "customer_collection_storage_error", "Unable to save the contact form"
            ) from None

    return guarded


@_private_contact_storage
async def submit_customer_collection(
    db: AsyncSession,
    *,
    context: BuyerContext,
    expected_revision: int,
    idempotency_key: str,
    values: dict[str, object],
    consent_version: str,
    accepted: bool,
) -> dict[str, object]:
    """The caller owns commit; neither readiness nor a customer ID comes from the body."""
    record, settings = await load_buyer_collection(db, context, for_update=True)
    scope = _collection_scope(record, "buyer_chat")

    async def apply() -> dict[str, object]:
        _collection_revision(record, expected_revision)
        if consent_version != record.consent_version:
            raise CustomerCollectionError(
                409,
                "customer_collection_schema_changed",
                "Consent edition is stale",
                field="consent",
            )
        if type(accepted) is not bool or set(values) != {"name", "phone", "email"}:
            raise CustomerCollectionError(422, "validation_error", "Invalid contact form")
        normalized = _contact_values(values, record.phone_default_region)
        if record.status == "completed":
            customer = await db.get(Customer, record.customer_id)
            if not accepted or any(customer.profile.get(k) != v for k, v in normalized.items()):
                raise CustomerCollectionError(
                    409,
                    "customer_collection_step_conflict",
                    "Completed collection cannot be changed",
                )
            return collection_receipt(record)
        if accepted:
            action_ref = (
                "website:" + sha256(f"{scope}:{record.id}:{idempotency_key}".encode()).hexdigest()
            )
            await _complete_contact_collection(
                db, record, normalized, action_ref=action_ref, source="website"
            )
        elif (
            record.accepted_values != normalized
            or record.next_field != "consent"
            or record.status != "collecting"
        ):
            record.accepted_values = normalized
            record.status = "collecting"
            record.skipped_at = None
            record.next_field = "consent"
            record.revision += 1
            await _flush_contact_collection(db)
        return collection_receipt(record)

    result, _ = await execute_idempotently(
        db,
        scope=scope,
        operation=f"customer.collection.submit:{record.id}",
        key=idempotency_key,
        request_data={**values, "consent": {"version": consent_version, "accepted": accepted}},
        action=apply,
    )
    return result


async def customer_collection_ready(
    db: AsyncSession,
    *,
    project_id: str,
    customer_id: str,
    identity_id: str,
) -> bool:
    _require_transaction(db)
    record = await db.scalar(
        select(CustomerContactCollection)
        .join(
            Customer,
            (Customer.project_id == CustomerContactCollection.project_id)
            & (Customer.id == CustomerContactCollection.customer_id)
            & (Customer.active_collection_id == CustomerContactCollection.id),
        )
        .where(
            Customer.project_id == project_id,
            Customer.id == customer_id,
            CustomerContactCollection.identity_id == identity_id,
            CustomerContactCollection.status == "completed",
            CustomerContactCollection.consent_accepted_at.is_not(None),
            CustomerContactCollection.consent_action_ref.is_not(None),
        )
    )
    return record is not None


async def customer_collection_skipped(
    db: AsyncSession, *, project_id: str, customer_id: str, identity_id: str
) -> bool:
    """A durable refusal permits conversation without claiming contact readiness."""
    _require_transaction(db)
    return (
        await db.scalar(
            select(CustomerContactCollection.id).where(
                CustomerContactCollection.project_id == project_id,
                CustomerContactCollection.customer_id == customer_id,
                CustomerContactCollection.identity_id == identity_id,
                CustomerContactCollection.status == "skipped",
                CustomerContactCollection.skipped_at.is_not(None),
            )
        )
        is not None
    )


def is_customer_collection_skip_text(value: object) -> bool:
    return isinstance(value, str) and value.strip().casefold() in {
        "пропустить форму",
        "продолжить без контактов",
    }


async def _skip_contact_collection(
    db: AsyncSession, record: CustomerContactCollection, *, source: str
) -> None:
    if record.status in {"completed", "skipped"}:
        return
    skipped_at = await db.scalar(select(func.clock_timestamp()))
    record.status = "skipped"
    record.next_field = None
    record.accepted_values = {}
    record.skipped_at = skipped_at
    record.revision += 1
    project = await db.get(Project, record.project_id)
    db.add(
        AuditLog(
            account_id=project.account_id,
            project_id=record.project_id,
            actor_id=None,
            system_actor="customer_collection",
            action="customer.collection.skipped",
            entity_type="customer",
            entity_id=record.customer_id,
            diff={"collection_id": record.id, "revision": str(record.revision), "source": source},
        )
    )
    await _flush_contact_collection(db)
    dialog = await db.get(DialogSession, record.session_id)
    if dialog is not None and dialog.reopen_count == record.dialog_generation:
        await enqueue_customer_pending_event(db, dialog=dialog)


@_private_contact_storage
async def skip_customer_collection(
    db: AsyncSession,
    *,
    context: BuyerContext,
    expected_revision: int,
    idempotency_key: str,
) -> dict[str, object]:
    record, _ = await load_buyer_collection(db, context, for_update=True)

    async def apply() -> dict[str, object]:
        _collection_revision(record, expected_revision)
        await _skip_contact_collection(db, record, source="website")
        return collection_receipt(record)

    result, _ = await execute_idempotently(
        db,
        scope=_collection_scope(record, "buyer_chat"),
        operation=f"customer.collection.skip:{record.id}",
        key=idempotency_key,
        request_data={"action": "skip_form"},
        action=apply,
    )
    return result


async def dialog_customer_identity(
    db: AsyncSession, *, dialog: DialogSession, channel: Channel
) -> CustomerIdentity | None:
    """Use the channel's canonical sender namespace, never another adapter's prefix."""
    provider, separator, sender = dialog.customer_id.partition(":")
    if provider != channel.provider or not separator or not sender:
        return None
    if provider == "max" and (not sender.isascii() or not sender.isdecimal() or int(sender) <= 0):
        return None
    return await db.scalar(
        select(CustomerIdentity).where(
            CustomerIdentity.project_id == dialog.project_id,
            CustomerIdentity.customer_id == dialog.customer_record_id,
            CustomerIdentity.channel_type == channel.provider,
            CustomerIdentity.id == sender
            if channel.provider == "website"
            else CustomerIdentity.external_user_id == sender,
        )
    )


@_private_contact_storage
async def skip_inbox_customer_collection(
    db: AsyncSession, *, inbox_event_id: str
) -> dict[str, object]:
    """An explicit whole-form command is independent of channel and current field."""
    event = await db.scalar(
        select(InboxEvent).where(InboxEvent.id == inbox_event_id).with_for_update()
    )
    if (
        event is None
        or event.event_type != "message"
        or event.status in {"ignored", "failed"}
        or not event.session_id
        or not is_customer_collection_skip_text(event.normalized_event.get("text"))
    ):
        raise CustomerCollectionError(401, "invalid_buyer_context", "Invalid collection event")
    record, dialog, _ = await _locked_chat_collection(
        db, project_id=event.project_id, session_id=event.session_id, require_private=False
    )
    if (
        event.channel_id != dialog.channel_id
        or event.normalized_event.get("customer_id") != dialog.customer_id
        or event.normalized_event.get("external_chat_id") != dialog.external_chat_id
        or dialog.state != "active"
    ):
        raise CustomerCollectionError(401, "customer_identity_mismatch", "Invalid chat identity")

    async def apply() -> dict[str, object]:
        event.normalized_event = {
            **event.normalized_event,
            "customer_collection": {"collection_id": record.id, "action": "skip_form"},
        }
        await _skip_contact_collection(db, record, source="inbox")
        return collection_receipt(record)

    receipt, _ = await execute_idempotently(
        db,
        scope=_collection_scope(record, "inbox"),
        operation=f"customer.collection.skip:{record.id}",
        key=event.id,
        request_data={"inbox_event_id": event.id, "action": "skip_form"},
        action=apply,
    )
    return receipt


async def _locked_chat_collection(
    db: AsyncSession,
    *,
    project_id: str,
    session_id: str,
    refresh_schema: bool = True,
    require_private: bool = True,
) -> tuple[CustomerContactCollection, DialogSession, StoredCollectionSettings]:
    _require_transaction(db)
    project = await db.scalar(
        select(Project)
        .where(Project.id == project_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    await _available_project(db, project)
    dialog = await db.scalar(
        select(DialogSession)
        .where(
            DialogSession.project_id == project_id,
            DialogSession.id == session_id,
        )
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    channel = await db.get(Channel, (project_id, dialog.channel_id)) if dialog else None
    if (
        dialog is None
        or channel is None
        or require_private
        and channel.provider != "website"
        and not dialog.external_chat_id.startswith(f"{channel.provider}:dialog:")
    ):
        raise CustomerCollectionError(
            422,
            "customer_collection_private_chat_required",
            "A private authenticated chat is required",
        )
    identity = await dialog_customer_identity(db, dialog=dialog, channel=channel)
    if identity is None:
        raise CustomerCollectionError(401, "customer_identity_mismatch", "Invalid chat identity")
    settings = await collection_settings(db, project)
    if not settings.configured:
        raise CustomerCollectionError(
            409, "customer_collection_not_configured", "Contact form consent is not configured"
        )
    record = await db.scalar(
        select(CustomerContactCollection)
        .where(
            CustomerContactCollection.project_id == project_id,
            CustomerContactCollection.customer_id == identity.customer_id,
            CustomerContactCollection.identity_id == identity.id,
        )
        .order_by(CustomerContactCollection.created_at.desc())
        .limit(1)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if record is None:
        record = CustomerContactCollection(
            project_id=project_id,
            customer_id=identity.customer_id,
            identity_id=identity.id,
            channel_id=channel.channel_id,
            session_id=dialog.id,
            dialog_generation=dialog.reopen_count,
            schema_revision=settings.revision,
            consent_version=settings.consent_version,
            phone_default_region=settings.phone_default_region,
            context_nonce=str(uuid4()),
            context_expires_at=datetime.now(UTC) + BUYER_CONTEXT_TTL,
        )
        db.add(record)
        await _flush_contact_collection(db)
    elif record.status != "completed" and refresh_schema:
        if record.schema_revision != settings.revision:
            record.revision += 1
            record.schema_revision = settings.revision
            record.consent_version = settings.consent_version
            record.phone_default_region = settings.phone_default_region
        record.session_id = dialog.id
        record.dialog_generation = dialog.reopen_count
        await _flush_contact_collection(db)
    return record, dialog, settings


@_private_contact_storage
async def prepare_customer_collection_question(
    db: AsyncSession,
    *,
    project_id: str,
    session_id: str,
) -> ChatMessage | None:
    """Prepare a durable service question, separate from ordinary AI history."""
    record, dialog, settings = await _locked_chat_collection(
        db,
        project_id=project_id,
        session_id=session_id,
    )
    if record.status in {"completed", "skipped"}:
        return None
    if dialog.state != "active":
        raise CustomerCollectionError(409, "customer_collection_step_conflict", "Chat is closed")
    questions = (
        await db.scalars(
            select(ChatMessage)
            .where(
                ChatMessage.project_id == project_id,
                ChatMessage.session_id == session_id,
                ChatMessage.role == "assistant",
                ChatMessage.content["source"].astext == "customer_collection",
            )
            .order_by(ChatMessage.created_at.desc())
        )
    ).all()
    binding = {
        "collection_id": record.id,
        "field": record.next_field,
        "revision": record.revision,
        "dialog_generation": dialog.reopen_count,
        "dialog_version": dialog.version,
    }
    for question in questions:
        if all(question.content.get(k) == v for k, v in binding.items()):
            return question
    actions = (
        ["skip"]
        if record.next_field == "email"
        else ["accept", "decline"]
        if record.next_field == "consent"
        else []
    )
    content = {
        "source": "customer_collection",
        **binding,
        "text": QUESTIONS[record.next_field]
        + "\nЧтобы продолжить без контактов, нажмите «Продолжить без контактов» "
        "или отправьте «Пропустить форму».",
        "actions": {action: uuid4().hex for action in [*actions, "skip_form"]},
    }
    if record.next_field == "consent":
        content["consent"] = {"version": record.consent_version, "text": settings.consent_text}
    question = ChatMessage(
        id=str(uuid4()),
        project_id=project_id,
        session_id=session_id,
        channel_id=dialog.channel_id,
        role="assistant",
        content=content,
        delivery_status="not_required",
    )
    db.add(question)
    await _flush_contact_collection(db)
    return question


@_private_contact_storage
async def accept_customer_collection_answer(
    db: AsyncSession,
    *,
    inbox_event_id: str,
    question_id: str,
) -> dict[str, object]:
    """Only a persisted adapter event can answer a persisted server question."""
    _require_transaction(db)
    # Match the worker's Inbox -> project -> dialog lock order, avoiding inversion.
    event = await db.scalar(
        select(InboxEvent)
        .where(InboxEvent.id == inbox_event_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    question = await db.get(ChatMessage, question_id)
    if (
        event is None
        or question is None
        or question.role != "assistant"
        or question.content.get("source") != "customer_collection"
        or question.project_id != event.project_id
        or question.channel_id != event.channel_id
        or event.status == "failed"
        or event.event_type not in {"message", "callback"}
    ):
        raise CustomerCollectionError(401, "invalid_buyer_context", "Invalid collection event")
    record, dialog, settings = await _locked_chat_collection(
        db,
        project_id=event.project_id,
        session_id=question.session_id,
        refresh_schema=False,
    )
    payload = event.normalized_event
    if (
        payload.get("customer_id") != dialog.customer_id
        or payload.get("external_chat_id") != dialog.external_chat_id
        or event.session_id not in (None, dialog.id)
        or question.content.get("collection_id") != record.id
        or question.content.get("dialog_generation") != dialog.reopen_count
    ):
        raise CustomerCollectionError(
            401, "customer_identity_mismatch", "Invalid collection binding"
        )
    event.session_id = dialog.id
    binding = {
        "collection_id": record.id,
        "question_id": question.id,
        "field": question.content.get("field"),
        "revision": question.content.get("revision"),
        "dialog_generation": question.content.get("dialog_generation"),
    }
    if payload.get("customer_collection") not in (None, binding):
        raise CustomerCollectionError(
            409, "customer_collection_step_conflict", "Event is already bound"
        )
    event.normalized_event = {**payload, "customer_collection": binding}

    async def apply() -> dict[str, object]:
        field = binding["field"]
        if record.status != "completed" and record.schema_revision != settings.revision:
            raise CustomerCollectionError(
                409, "customer_collection_schema_changed", "Prepare a question for the current form"
            )
        if record.session_id != dialog.id or record.dialog_generation != dialog.reopen_count:
            raise CustomerCollectionError(
                409, "customer_collection_step_conflict", "Collection dialog has changed"
            )
        if (
            record.status in {"completed", "skipped"}
            or field != record.next_field
            or binding["revision"] != record.revision
        ):
            raise CustomerCollectionError(
                409,
                "customer_collection_step_conflict",
                "Answer does not match the current question",
            )
        try:
            action = None
            value = payload.get("text")
            if event.event_type == "callback":
                action = _collection_callback_action(value, question.content.get("actions", {}))
            elif event.event_type == "message" and isinstance(value, str):
                command = value.strip().casefold()
                if field == "email" and command == "пропустить email":
                    action = "skip"
                elif field == "consent":
                    action = {"согласен": "accept", "не согласен": "decline"}.get(command)
            if action == "skip_form" or (
                event.event_type == "message" and is_customer_collection_skip_text(value)
            ):
                await _skip_contact_collection(db, record, source="inbox")
                return collection_receipt(record)
            if field == "consent":
                if action not in {"accept", "decline"}:
                    raise _contact_error(
                        "consent", "Ответьте «Согласен» / «Не согласен» или используйте кнопку."
                    )
                if action == "accept":
                    if set(record.accepted_values) != {"name", "phone", "email"}:
                        raise CustomerCollectionError(
                            409, "customer_collection_not_ready", "Required fields are missing"
                        )
                    normalized = _contact_values(
                        record.accepted_values, record.phone_default_region
                    )
                    await _complete_contact_collection(
                        db, record, normalized, action_ref=f"inbox:{event.id}", source="inbox"
                    )
            else:
                if event.event_type == "callback" and not (field == "email" and action == "skip"):
                    raise _contact_error(field, "Ответьте на текущий вопрос сообщением.")
                if field == "name":
                    normalized = normalize_customer_name(value)
                elif field == "phone":
                    normalized = normalize_customer_phone(value, record.phone_default_region)
                elif field == "email":
                    if action == "skip":
                        normalized = None
                    elif not isinstance(value, str) or not value.strip():
                        raise _contact_error("email", "Укажите email или нажмите «Пропустить».")
                    else:
                        normalized = normalize_customer_email(value)
                else:
                    raise CustomerCollectionError(
                        409, "customer_collection_step_conflict", "Invalid collection question"
                    )
                record.accepted_values = {**record.accepted_values, field: normalized}
                record.status = "collecting"
                record.next_field = {"name": "phone", "phone": "email", "email": "consent"}[field]
                record.revision += 1
                await _flush_contact_collection(db)
        except CustomerCollectionError as exc:
            if exc.status_code != 422:
                raise
            return {**collection_receipt(record), "error": {"field": exc.field, "reason": str(exc)}}
        return collection_receipt(record)

    result, _ = await execute_idempotently(
        db,
        scope=_collection_scope(record, "inbox"),
        operation=f"customer.collection.answer:{record.id}",
        key=event.id,
        request_data={"inbox_event_id": event.id, "question_id": question.id},
        action=apply,
    )
    return result


def customer_pending_context(dialog: DialogSession) -> dict[str, object]:
    """The server cursor binds pending input to one conversation context."""
    return {
        "session_id": dialog.id,
        "generation": dialog.reopen_count,
        "release_id": dialog.release_id,
        "customer_id": dialog.customer_record_id,
        "version": dialog.version,
    }


async def customer_context_closed_at(db: AsyncSession, *, dialog: DialogSession) -> datetime | None:
    if dialog.state == "closed":
        return dialog.closed_at
    if not dialog.reopen_count:
        return None
    value = await db.scalar(
        select(DomainEvent.payload["previous_closed_at"].as_string())
        .where(
            DomainEvent.project_id == dialog.project_id,
            DomainEvent.session_id == dialog.id,
            DomainEvent.event_type == "dialog.session_reopened",
            DomainEvent.payload["reopen_count"].as_integer() == dialog.reopen_count,
        )
        .order_by(DomainEvent.occurred_at.desc())
        .limit(1)
    )
    return datetime.fromisoformat(value) if isinstance(value, str) else None


async def customer_pending_context_matches(
    db: AsyncSession, *, event: InboxEvent, dialog: DialogSession
) -> bool:
    pending = event.normalized_event.get("customer_pending")
    if not isinstance(pending, dict):
        return False
    root = await db.get(InboxEvent, pending.get("root_id"))
    if (
        event.session_id != dialog.id
        or root is None
        or root.project_id != event.project_id
        or root.session_id != dialog.id
    ):
        return False
    cursor = root.normalized_event.get("customer_cursor")
    return dialog.state == "active" and cursor == customer_pending_context(dialog)


async def enqueue_customer_pending_event(
    db: AsyncSession, *, dialog: DialogSession, current_event_id: str | None = None
) -> str | None:
    """Wake the oldest persisted input; waiting for a form never consumes retries."""
    from ai_seller_core.jobs.repository import enqueue_job

    _require_transaction(db)
    await _flush_contact_collection(db)
    roots = (
        await db.scalars(
            select(InboxEvent).where(
                InboxEvent.project_id == dialog.project_id,
                InboxEvent.session_id == dialog.id,
                InboxEvent.normalized_event["customer_cursor"].is_not(None),
            )
        )
    ).all()
    root = next(
        (
            row
            for row in roots
            if row.normalized_event.get("customer_cursor") == customer_pending_context(dialog)
        ),
        None,
    )
    first_question_at = await db.scalar(
        select(func.min(ChatMessage.created_at)).where(
            ChatMessage.project_id == dialog.project_id,
            ChatMessage.session_id == dialog.id,
            ChatMessage.content["source"].as_string() == "customer_collection",
            ChatMessage.content["dialog_generation"].as_integer() == dialog.reopen_count,
        )
    )
    channel = await db.get(Channel, (dialog.project_id, dialog.channel_id))
    closed_at = await customer_context_closed_at(db, dialog=dialog)
    candidates = (
        await db.scalars(
            select(InboxEvent)
            .where(
                InboxEvent.project_id == dialog.project_id,
                InboxEvent.channel_id == dialog.channel_id,
                InboxEvent.normalized_event["customer_id"].as_string() == dialog.customer_id,
                InboxEvent.normalized_event["external_chat_id"].as_string()
                == dialog.external_chat_id,
                InboxEvent.status.in_(("waiting_customer", "received", "queued", "processing")),
            )
            .order_by(InboxEvent.received_at, InboxEvent.id)
        )
    ).all()
    for event in candidates:
        bound = event.normalized_event.get("customer_pending")
        if bound is None:
            if (
                root is None
                or dialog.state != "active"
                or closed_at is not None
                and event.received_at <= closed_at
                or event.event_type != "message"
                or event.normalized_event.get("customer_collection") is not None
                or channel.provider != "website"
                and (first_question_at is None or event.received_at > first_question_at)
            ):
                continue
            locked = await db.scalar(
                select(InboxEvent)
                .where(
                    InboxEvent.id == event.id,
                )
                .with_for_update(skip_locked=True)
            )
            if locked is not None:
                locked.session_id = dialog.id
                locked.normalized_event = {
                    **locked.normalized_event,
                    "customer_pending": {"root_id": root.id},
                }
            root_id = root.id
        elif not await customer_pending_context_matches(db, event=event, dialog=dialog):
            # Callers already hold project/session locks. Never wait here on an
            # Inbox row owned by a worker that is waiting for those same locks.
            stale = await db.scalar(
                select(InboxEvent)
                .where(
                    InboxEvent.id == event.id,
                    InboxEvent.project_id == dialog.project_id,
                    InboxEvent.status.in_(("waiting_customer", "received")),
                )
                .with_for_update(skip_locked=True)
                .execution_options(populate_existing=True)
            )
            if stale is not None:
                stale.status = "ignored"
                stale.processed_at = datetime.now(UTC)
                stale.last_error = "customer_pending_context_stale"
            continue
        else:
            root_id = bound["root_id"]
        if event.id == current_event_id:
            return event.id
        await enqueue_job(
            db,
            project_id=event.project_id,
            queue="inbound_dialog",
            kind="process_inbound_event",
            payload={
                "inbox_event_id": event.id,
                "project_id": event.project_id,
                "customer_pending_root_id": root_id,
            },
            idempotency_key=f"customer-resume:{event.id}:{dialog.reopen_count}:{dialog.version}",
            correlation_id=event.correlation_id,
        )
        return event.id
    return None


# Read projections deliberately consume stored facts only. Live business-summary
# extraction and proposal creation are later stages, not work performed by GET.
def customer_contacts_visible(principal: Principal) -> bool:
    return "customers:contacts:read" in principal.scopes


async def _customer_read_project(
    db: AsyncSession, principal: Principal, project_id: str
) -> Project:
    _require_transaction(db)
    require_scopes(principal, ("dialogs:read",))
    return await require_project_belongs_to_account(
        db, account_id=principal.account_id, project_id=project_id
    )


def _customer_read_statement(principal: Principal, project_id: str):
    statement = select(Customer).where(Customer.project_id == project_id)
    if not can_access_project(principal.role, ProjectPermission.READ):
        statement = statement.where(
            Customer.id.in_(
                select(DialogSession.customer_record_id).where(
                    DialogSession.project_id == project_id,
                    DialogSession.id.in_(visible_dialog_ids(principal, project_id=project_id)),
                )
            )
        )
    return statement


async def read_customer_record(
    db: AsyncSession, *, principal: Principal, project_id: str, customer_id: str
) -> Customer:
    await _customer_read_project(db, principal, project_id)
    customer = await db.scalar(
        _customer_read_statement(principal, project_id).where(Customer.id == customer_id)
    )
    if customer is None:
        raise LookupError("Customer not found")
    return customer


async def _visible_customer_identities(db, principal, project_id, customer_ids):
    statement = select(CustomerIdentity).where(
        CustomerIdentity.project_id == project_id, CustomerIdentity.customer_id.in_(customer_ids)
    )
    if not can_access_project(principal.role, ProjectPermission.READ):
        transport = (
            CustomerIdentity.channel_type
            + ":"
            + case(
                (CustomerIdentity.channel_type == "website", CustomerIdentity.id),
                else_=CustomerIdentity.external_user_id,
            )
        )
        statement = statement.where(
            select(DialogSession.id)
            .where(
                DialogSession.project_id == project_id,
                DialogSession.customer_record_id == CustomerIdentity.customer_id,
                DialogSession.customer_id == transport,
                DialogSession.id.in_(visible_dialog_ids(principal, project_id=project_id)),
            )
            .exists()
        )
    return (
        await db.scalars(statement.order_by(CustomerIdentity.created_at, CustomerIdentity.id))
    ).all()


def _scoped_lead_statement(principal: Principal, project_id: str):
    return (
        select(Lead)
        .join(
            DialogSession,
            (DialogSession.id == Lead.session_id) & (DialogSession.project_id == Lead.project_id),
        )
        .outerjoin(
            Customer, (Customer.id == Lead.customer_id) & (Customer.project_id == Lead.project_id)
        )
        .where(
            Lead.project_id == project_id,
            DialogSession.id.in_(visible_dialog_ids(principal, project_id=project_id)),
            or_(Lead.customer_id.is_(None), Customer.id.is_not(None)),
            or_(
                DialogSession.customer_record_id.is_(None),
                Lead.customer_id.is_(None),
                Lead.customer_id == DialogSession.customer_record_id,
            ),
        )
    )


async def _customer_read_stats(db, principal, project_id, customer_ids):
    sessions = (
        await db.execute(
            select(
                DialogSession.customer_record_id,
                func.count(),
                func.max(DialogSession.last_activity_at),
            )
            .where(
                DialogSession.project_id == project_id,
                DialogSession.customer_record_id.in_(customer_ids),
                DialogSession.id.in_(visible_dialog_ids(principal, project_id=project_id)),
            )
            .group_by(DialogSession.customer_record_id)
        )
    ).all()
    customer_ref = func.coalesce(Lead.customer_id, DialogSession.customer_record_id)
    leads = (
        await db.execute(
            _scoped_lead_statement(principal, project_id)
            .with_only_columns(customer_ref, func.count())
            .where(customer_ref.in_(customer_ids))
            .group_by(customer_ref)
        )
    ).all()
    return {row[0]: (row[1], row[2]) for row in sessions}, {row[0]: row[1] for row in leads}


async def list_customer_records(
    db: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    limit: int,
    after: tuple[datetime, str] | None = None,
    channel_id: str | None = None,
    channel_type: str | None = None,
    collection_status: str | None = None,
    since: datetime | None = None,
    until: datetime | None = None,
) -> tuple[list[dict[str, object]], bool]:
    await _customer_read_project(db, principal, project_id)
    statement = _customer_read_statement(principal, project_id)
    if channel_id is not None or channel_type is not None:
        dialogs = (
            select(DialogSession.customer_record_id)
            .join(
                Channel,
                (
                    (Channel.project_id == DialogSession.project_id)
                    & (Channel.channel_id == DialogSession.channel_id)
                ),
            )
            .where(
                DialogSession.project_id == project_id,
                DialogSession.id.in_(visible_dialog_ids(principal, project_id=project_id)),
            )
        )
        if channel_id is not None:
            dialogs = dialogs.where(Channel.channel_id == channel_id)
        if channel_type is not None:
            dialogs = dialogs.where(Channel.provider == channel_type)
        statement = statement.where(Customer.id.in_(dialogs))
    if collection_status is not None:
        collections = select(CustomerContactCollection.customer_id).where(
            CustomerContactCollection.project_id == project_id,
            CustomerContactCollection.status == collection_status,
        )
        if not can_access_project(principal.role, ProjectPermission.READ):
            collections = collections.where(
                CustomerContactCollection.session_id.in_(
                    visible_dialog_ids(principal, project_id=project_id)
                )
            )
        statement = statement.where(Customer.id.in_(collections))
    if since is not None:
        statement = statement.where(Customer.created_at >= since)
    if until is not None:
        statement = statement.where(Customer.created_at < until)
    if after is not None:
        timestamp, row_id = after
        statement = statement.where(
            or_(
                Customer.created_at < timestamp,
                (Customer.created_at == timestamp) & (Customer.id < row_id),
            )
        )
    rows = (
        await db.scalars(
            statement.order_by(Customer.created_at.desc(), Customer.id.desc()).limit(limit + 1)
        )
    ).all()
    page = rows[:limit]
    ids = [row.id for row in page]
    stats, lead_counts = await _customer_read_stats(db, principal, project_id, ids)
    identities = await _visible_customer_identities(db, principal, project_id, ids)
    types = {row_id: set() for row_id in ids}
    for identity in identities:
        types[identity.customer_id].add(identity.channel_type)
    contacts_visible = customer_contacts_visible(principal)
    return [
        {
            "id": row.id,
            "project_id": row.project_id,
            "display_name": (row.profile or {}).get("name") if contacts_visible else None,
            "contacts_visible": contacts_visible,
            "channel_types": sorted(types[row.id]),
            "dialog_count": stats.get(row.id, (0, None))[0],
            "lead_count": lead_counts.get(row.id, 0),
            "last_activity_at": stats.get(row.id, (0, None))[1],
            "created_at": row.created_at,
            "updated_at": row.updated_at,
        }
        for row in page
    ], len(rows) > limit


async def read_customer_card(
    db: AsyncSession, *, principal: Principal, project_id: str, customer_id: str
):
    row = await read_customer_record(
        db, principal=principal, project_id=project_id, customer_id=customer_id
    )
    identities = await _visible_customer_identities(db, principal, project_id, [customer_id])
    collection_statement = select(CustomerContactCollection).where(
        CustomerContactCollection.project_id == project_id,
        CustomerContactCollection.customer_id == customer_id,
        CustomerContactCollection.identity_id.in_([identity.id for identity in identities]),
    )
    if not can_access_project(principal.role, ProjectPermission.READ):
        collection_statement = collection_statement.where(
            CustomerContactCollection.session_id.in_(
                visible_dialog_ids(principal, project_id=project_id)
            )
        )
    collections = (
        await db.scalars(
            collection_statement.order_by(
                CustomerContactCollection.created_at, CustomerContactCollection.id
            )
        )
    ).all()
    stats, leads = await _customer_read_stats(db, principal, project_id, [customer_id])
    business = await read_customer_business_state(
        db, principal=principal, project_id=project_id, customer_id=customer_id
    )
    contacts_visible = customer_contacts_visible(principal)
    return {
        "id": row.id,
        "project_id": project_id,
        "revision": row.revision,
        "profile": dict(row.profile or {}) if contacts_visible else None,
        "contacts_visible": contacts_visible,
        "consent_status": row.consent_status,
        "consent_version": row.consent_version,
        "identities": [
            {
                "id": identity.id,
                "channel_type": identity.channel_type,
                "external_user_id": identity.external_user_id if contacts_visible else None,
                "verification_status": identity.verification_status,
                "verified_at": identity.verified_at,
            }
            for identity in identities
        ],
        "collections": [
            {
                key: getattr(collection, key)
                for key in (
                    "id",
                    "identity_id",
                    "channel_id",
                    "session_id",
                    "dialog_generation",
                    "status",
                    "next_field",
                    "revision",
                    "consent_version",
                    "consent_accepted_at",
                    "completed_at",
                    "skipped_at",
                )
            }
            for collection in collections
        ],
        "summary": business["summary"],
        "prepared_results": business["prepared_results"],
        "dialog_count": stats.get(customer_id, (0, None))[0],
        "lead_count": leads.get(customer_id, 0),
        "dialogs_url": f"/api/v1/projects/{project_id}/dialogs?customer_record_id={customer_id}",
        "leads_url": f"/api/v1/projects/{project_id}/leads?customer_id={customer_id}",
        "created_at": row.created_at,
        "updated_at": row.updated_at,
    }


_LEAD_STATUS_TRANSITIONS = {
    "new": frozenset({"in_progress", "cancelled"}),
    "in_progress": frozenset({"completed", "cancelled"}),
    "completed": frozenset(),
    "cancelled": frozenset(),
}


async def _lead_status_history(db, project_id, rows):
    by_lead = {row.id: [] for row in rows}
    revisions = {row.id: row.revision for row in rows}
    changes = await db.scalars(
        select(AuditLog)
        .where(
            AuditLog.project_id == project_id,
            AuditLog.account_id
            == select(Project.account_id).where(Project.id == project_id).scalar_subquery(),
            AuditLog.entity_type == "lead",
            AuditLog.entity_id.in_(by_lead),
            AuditLog.action == "lead.status_changed",
        )
        .order_by(AuditLog.created_at, AuditLog.id)
    )
    for change in changes:
        diff = change.diff or {}
        try:
            revision = int(diff.get("revision", ""))
        except (ValueError, TypeError):
            continue
        old, new = diff.get("from_status"), diff.get("to_status")
        if (
            change.actor_id is None
            or diff.get("actor_role") not in {"owner", "admin", "operator"}
            or old not in _LEAD_STATUS_TRANSITIONS
            or new not in _LEAD_STATUS_TRANSITIONS[old]
            or not 1 < revision <= revisions[change.entity_id]
        ):
            continue
        by_lead[change.entity_id].append(
            {
                "id": change.id,
                "revision": revision,
                "from_status": old,
                "to_status": new,
                "actor_id": change.actor_id,
                "actor_role": diff["actor_role"],
                "origin": "staff",
                "created_at": change.created_at,
            }
        )
    for history in by_lead.values():
        history.sort(key=lambda item: (item["revision"], item["id"]))
    return by_lead


async def _lead_read_projection(db, project_id, rows):
    if not rows:
        return []
    lead_ids = [row.id for row in rows]
    dialogs = {
        dialog.id: dialog
        for dialog in await db.scalars(
            select(DialogSession).where(
                DialogSession.project_id == project_id,
                DialogSession.id.in_({row.session_id for row in rows}),
            )
        )
    }
    history = await _lead_status_history(db, project_id, rows)
    items = (
        await db.scalars(
            select(LeadItem)
            .where(
                LeadItem.project_id == project_id,
                LeadItem.lead_id.in_(lead_ids),
                or_(
                    LeadItem.product_id.is_(None),
                    select(Product.id)
                    .where(Product.id == LeadItem.product_id, Product.project_id == project_id)
                    .exists(),
                ),
            )
            .order_by(LeadItem.created_at, LeadItem.id)
        )
    ).all()
    by_lead = {lead_id: [] for lead_id in lead_ids}
    snapshot_fields = {
        "id",
        "product_id",
        "sku",
        "name",
        "title",
        "brand",
        "unit",
        "price",
        "currency",
        "availability",
        "stock",
        "in_stock",
        "attributes",
        "description",
    }
    for item in items:
        snapshot = {
            key: value
            for key, value in (item.product_snapshot or {}).items()
            if key in snapshot_fields
        }
        by_lead[item.lead_id].append(
            {
                "id": item.id,
                "product_id": item.product_id,
                "quantity": item.quantity,
                "product_snapshot": redact_sensitive_data(
                    snapshot, mask_personal_data=True, preserve_commercial_numbers=True
                ),
            }
        )
    return [
        {
            "id": row.id,
            "project_id": row.project_id,
            "customer_id": row.customer_id,
            "session_id": row.session_id,
            "status": row.status,
            "revision": row.revision,
            "customer_confirmed": row.customer_confirmed,
            "consent_given": row.consent_given,
            "confirmation_source": (
                (_lead_confirmation_projection(row) or {}).get("method", "stored_flag")
                if row.customer_confirmed
                else None
            ),
            "confirmation_proof": (_lead_confirmation_projection(row)),
            "proposal_id": row.proposal_id,
            "need_id": (_lead_confirmation_projection(row) or {}).get("need_id"),
            "channel_id": dialogs[row.session_id].channel_id,
            "customer_url": f"/api/v1/projects/{project_id}/customers/{row.customer_id}"
            if row.customer_id is not None
            else None,
            "messages_url": f"/api/v1/dialogs/{row.session_id}/messages",
            "status_history": history[row.id],
            "items": by_lead[row.id],
            "created_at": row.created_at,
            "updated_at": row.updated_at,
        }
        for row in rows
    ]


async def list_customer_leads(
    db: AsyncSession,
    *,
    principal: Principal,
    project_id: str,
    limit: int,
    after: tuple[datetime, str] | None = None,
    customer_id: str | None = None,
    session_id: str | None = None,
    status: str | None = None,
):
    await _customer_read_project(db, principal, project_id)
    if customer_id is not None:
        await read_customer_record(
            db, principal=principal, project_id=project_id, customer_id=customer_id
        )
    if session_id is not None:
        await require_dialog_access(
            db,
            principal,
            project_id=project_id,
            session_id=session_id,
            required_scopes=("dialogs:read",),
        )
    statement = _scoped_lead_statement(principal, project_id)
    if customer_id is not None:
        statement = statement.where(
            func.coalesce(Lead.customer_id, DialogSession.customer_record_id) == customer_id
        )
    if session_id is not None:
        statement = statement.where(Lead.session_id == session_id)
    if status is not None:
        statement = statement.where(Lead.status == status)
    if after is not None:
        timestamp, row_id = after
        statement = statement.where(
            or_(Lead.created_at < timestamp, (Lead.created_at == timestamp) & (Lead.id < row_id))
        )
    rows = (
        await db.scalars(
            statement.order_by(Lead.created_at.desc(), Lead.id.desc()).limit(limit + 1)
        )
    ).all()
    return await _lead_read_projection(db, project_id, rows[:limit]), len(rows) > limit


async def require_customer_lead_access(
    db, *, principal, project_id, lead_id, write=False, for_update=False
):
    _require_transaction(db)
    require_scopes(principal, ("dialogs:write" if write else "dialogs:read",))
    await require_project_belongs_to_account(
        db, account_id=principal.account_id, project_id=project_id
    )
    statement = _scoped_lead_statement(principal, project_id).where(Lead.id == lead_id)
    if for_update:
        statement = statement.with_for_update(of=Lead).execution_options(populate_existing=True)
    row = await db.scalar(statement)
    if row is None:
        raise LookupError("Lead not found")
    return row


async def read_customer_lead(db, *, principal, project_id, lead_id):
    row = await require_customer_lead_access(
        db, principal=principal, project_id=project_id, lead_id=lead_id
    )
    return (await _lead_read_projection(db, project_id, [row]))[0]


def _lead_response_json(value):
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, Decimal):
        return str(value)
    raise TypeError("Unsupported lead response value")


async def patch_customer_lead_status(
    db, *, principal, project_id, lead_id, status, expected_revision, idempotency_key
):
    row = await require_customer_lead_access(
        db,
        principal=principal,
        project_id=project_id,
        lead_id=lead_id,
        write=True,
        for_update=True,
    )
    if status not in _LEAD_STATUS_TRANSITIONS:
        raise CustomerCollectionError(
            422, "validation_error", "Invalid lead status", field="status"
        )

    async def apply():
        if row.revision != expected_revision:
            raise CustomerCollectionError(409, "lead_revision_conflict", "Lead revision is stale")
        if row.status != status:
            if status not in _LEAD_STATUS_TRANSITIONS.get(row.status, ()):
                raise CustomerCollectionError(
                    409,
                    "lead_status_transition_conflict",
                    "Lead status transition is not permitted",
                    field="status",
                )
            previous = row.status
            changed_at = datetime.now(UTC)
            row.status = status
            row.revision += 1
            row.updated_at = changed_at
            db.add(
                AuditLog(
                    account_id=principal.account_id,
                    project_id=project_id,
                    actor_id=principal.user_id,
                    action="lead.status_changed",
                    entity_type="lead",
                    entity_id=row.id,
                    diff={
                        "from_status": previous,
                        "to_status": status,
                        "revision": str(row.revision),
                        "actor_role": principal.role.value,
                    },
                    created_at=changed_at,
                )
            )
            await db.flush()
        result = (await _lead_read_projection(db, project_id, [row]))[0]
        return json.loads(json.dumps(result, default=_lead_response_json))

    scope_hash = sha256(
        json.dumps(
            [principal.account_id, principal.user_id, project_id], separators=(",", ":")
        ).encode()
    ).hexdigest()
    result, _ = await execute_idempotently(
        db,
        scope=f"lead-status:{scope_hash}",
        operation=f"lead.status.patch:{lead_id}",
        key=idempotency_key,
        request_data={"status": status},
        action=apply,
    )
    return result


def customer_capacity_revision(project: Project) -> int:
    value = (project.settings or {}).get("customer_capacity", {}).get("revision", 1)
    if type(value) is not int or value < 1:
        raise ValueError("Invalid customer capacity revision")
    return value


async def customer_capacity_state(db: AsyncSession, *, project: Project):
    _require_transaction(db)
    purchased = int(
        await db.scalar(
            select(func.count())
            .select_from(CustomerCapacityPurchase)
            .where(CustomerCapacityPurchase.project_id == project.id)
        )
        or 0
    )
    used = int(
        await db.scalar(
            select(func.count()).select_from(Customer).where(Customer.project_id == project.id)
        )
        or 0
    )
    limit = 50 + 50 * purchased
    return {
        "used": used,
        "base_limit": 50,
        "purchased_packages": purchased,
        "purchased_slots": purchased * 50,
        "effective_limit": limit,
        "available_slots": max(0, limit - used),
        "package": {"slots": 50, "price_dancoin": "100", "expires_at": None},
        "revision": customer_capacity_revision(project),
    }


def _customer_purchase_receipt(purchase: CustomerCapacityPurchase):
    return {
        "id": purchase.id,
        "slots": purchase.slots,
        "charged_dancoin": "100",
        "expires_at": None,
        "capacity_revision": purchase.capacity_revision,
        "effective_limit": purchase.effective_limit,
    }


async def purchase_customer_capacity(
    db: AsyncSession,
    *,
    account_id: str,
    project_id: str,
    actor_id: str,
    expected_revision: int,
    idempotency_key: str,
    request_data: dict[str, object],
):
    _require_transaction(db)
    project = await db.scalar(
        select(Project)
        .where(Project.id == project_id, Project.account_id == account_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if project is None:
        raise LookupError("Project not found")
    await _available_project(db, project)
    key_hash = sha256(idempotency_key.encode()).hexdigest()

    body_hash = sha256(
        json.dumps(request_data, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    previous = await db.scalar(
        select(CustomerCapacityPurchase).where(
            CustomerCapacityPurchase.project_id == project_id,
            CustomerCapacityPurchase.idempotency_key_hash == key_hash,
        )
    )
    if previous is not None:
        if previous.request_hash != body_hash:
            raise CustomerCollectionError(
                409, "idempotency_conflict", "Idempotency key payload changed"
            )
        return _customer_purchase_receipt(previous)
    if request_data:
        raise CustomerCollectionError(
            422, "validation_error", "The capacity package is server-owned"
        )

    async def apply():
        revision = customer_capacity_revision(project)
        if revision != expected_revision:
            raise CustomerCollectionError(
                409, "customer_capacity_revision_conflict", "Capacity revision is stale"
            )
        purchase_id = str(uuid4())
        reference = f"customer-capacity:{project_id}:{key_hash}"
        try:
            transaction = await spend_dancoin(
                db,
                account_id=account_id,
                reference=reference,
                amount=Decimal("100.00"),
                purpose="customer_capacity_purchase",
            )
        except (InsufficientDancoinError, OutstandingDancoinDebtError):
            raise CustomerCollectionError(
                402,
                "customer_capacity_insufficient_funds",
                "Available Dancoin does not permit this purchase",
            ) from None
        capacity = await customer_capacity_state(db, project=project)
        next_revision = revision + 1
        settings = dict(project.settings or {})
        settings["customer_capacity"] = {
            **dict(settings.get("customer_capacity") or {}),
            "revision": next_revision,
        }
        project.settings = settings
        purchase = CustomerCapacityPurchase(
            id=purchase_id,
            project_id=project_id,
            account_id=account_id,
            business_reference=reference,
            idempotency_key_hash=key_hash,
            request_hash=body_hash,
            transaction_id=transaction.id,
            slots=50,
            charged_amount=Decimal("100.00"),
            capacity_revision=next_revision,
            effective_limit=capacity["effective_limit"] + 50,
        )
        db.add(purchase)
        db.add(
            AuditLog(
                account_id=account_id,
                project_id=project_id,
                actor_id=actor_id,
                action="customer.capacity.purchased",
                entity_type="customer_capacity_purchase",
                entity_id=purchase_id,
                diff={
                    "purchase_id": purchase_id,
                    "slots": "50",
                    "charged_dancoin": "100",
                    "capacity_revision": str(next_revision),
                },
            )
        )
        await db.flush()
        return _customer_purchase_receipt(purchase)

    result, _ = await execute_idempotently(
        db,
        scope=f"account:{account_id}:project:{project_id}",
        operation="customer.capacity.purchase",
        key=idempotency_key,
        request_data=request_data,
        action=apply,
    )
    return result


def _business_id(run, kind):
    from uuid import NAMESPACE_URL, uuid5

    return str(
        uuid5(
            NAMESPACE_URL,
            f"{kind}:{run.project_id}:{run.session_id}:{run.generation}:{run.inbox_id}",
        )
    )


def _business_fact(run, *, kind, text, parameters=None, source_options=(), origin="buyer"):
    from ai_seller_core.persistence.safe_json import project_ai_data

    return {
        "id": str(uuid4()),
        "need_id": run.need_id,
        "kind": kind,
        "origin": origin,
        "text": project_ai_data(text),
        "parameters": project_ai_data(parameters or {}),
        "source_messages": [{"session_id": run.session_id, "message_id": run.inbound_message_id}],
        "source_options": list(source_options),
    }


async def load_buyer_business_run(db, *, context, inbox_id, text):
    from ai_seller_core.dialog.tool_executor import BuyerBusinessRun
    from ai_seller_core.persistence.application_models import CustomerNeed, LeadProposal
    from ai_seller_core.persistence.safe_json import project_ai_data

    dialog = await db.get(DialogSession, context.session_id)
    run = BuyerBusinessRun(
        project_id=context.project_id,
        session_id=context.session_id,
        inbox_id=inbox_id,
        release_id=context.release_id,
        generation=dialog.reopen_count,
        lease_fence=context.lease.fence,
        lease_owner=context.lease.owner,
        message=text,
        inbound_message_id=str(uuid4()),
    )
    need = await db.scalar(
        select(CustomerNeed).where(
            CustomerNeed.project_id == run.project_id,
            CustomerNeed.session_id == run.session_id,
            CustomerNeed.customer_id == dialog.customer_record_id,
            CustomerNeed.dialog_generation == run.generation,
            CustomerNeed.status == "active",
        )
    )
    run.need_id = need.id if need is not None else _business_id(run, "need")
    options = []
    if need is not None:
        for fact in need.facts:
            if fact.get("kind") != "option":
                continue
            if fact.get("criteria_hash") != _business_criteria_hash(need.parameters):
                continue
            refs = fact.get("source_messages", [])
            if not refs:
                continue
            shown = await db.get(ChatMessage, refs[0]["message_id"])
            if (
                shown is not None
                and shown.project_id == run.project_id
                and shown.session_id == run.session_id
                and shown.delivery_status in {"sent", "delivered", "read"}
            ):
                options.append(fact)
    # Only the most recently rendered option set has meaningful ordinal positions.
    if options:
        last_message = options[-1]["source_messages"][0]["message_id"]
        options = [f for f in options if f["source_messages"][0]["message_id"] == last_message]
    run.safe_context = {
        "need_id": run.need_id,
        "description": need.description if need else "",
        "parameters": project_ai_data(need.parameters if need else {}),
        "shown_options": [_business_ai_option(option) for option in options],
        "selection": [
            _business_ai_option(f)
            for f in (need.facts if need else [])
            if f.get("kind") == "selection" and not f.get("superseded")
        ],
    }
    pending = await db.scalar(
        select(LeadProposal).where(
            LeadProposal.project_id == run.project_id,
            LeadProposal.session_id == run.session_id,
            LeadProposal.dialog_generation == run.generation,
            LeadProposal.need_id == run.need_id,
            LeadProposal.status == "pending",
            LeadProposal.expires_at > func.clock_timestamp(),
        )
    )
    if pending is not None:
        run.safe_context["pending_proposal"] = {
            "proposal_id": pending.id,
            "revision": pending.revision,
            "status": pending.status,
            "need": pending.need,
            "expires_at": pending.expires_at.isoformat(),
        }
    choice = _resolve_business_choice(run.message, options)
    if choice is not None:
        run.safe_context["selection"] = [_business_ai_option(choice)]
        run.operations.append(
            _business_fact(
                run,
                kind="selection",
                text=choice["text"],
                parameters=choice["parameters"],
                source_options=[choice["id"]],
            )
        )
    decided = await db.scalar(
        select(LeadProposal)
        .where(
            LeadProposal.project_id == run.project_id,
            LeadProposal.session_id == run.session_id,
            LeadProposal.need_id == run.need_id,
            LeadProposal.dialog_generation == run.generation,
            LeadProposal.status.in_(("confirmed", "cancelled")),
        )
        .order_by(LeadProposal.updated_at.desc(), LeadProposal.id.desc())
        .limit(1)
    )
    if decided is not None:
        lead_id = await db.scalar(
            select(Lead.id).where(Lead.project_id == run.project_id, Lead.proposal_id == decided.id)
        )
        run.safe_context["local_confirmation"] = {
            "status": decided.status,
            "lead_id": lead_id,
            "proposal_id": decided.id,
            "revision": decided.revision,
        }
    return run


def _resolve_business_choice(message, options):
    import re

    normalized = message.strip().casefold().rstrip(".!")
    if "?" in normalized or not options:
        return None
    ordinals = {
        "1": 1,
        "2": 2,
        "3": 3,
        "4": 4,
        "5": 5,
        "первый": 1,
        "второй": 2,
        "третий": 3,
        "четвертый": 4,
        "четвёртый": 4,
        "пятый": 5,
    }
    match = re.fullmatch(
        r"(?:(?:выбираю|беру|подходит|вариант)\s+)?"
        r"([1-5]|первый|второй|третий|четвертый|четвёртый|пятый)(?:\s+вариант)?",
        normalized,
    )
    if match:
        ordinal = ordinals[match[1]]
        matches = [f for f in options if f["parameters"].get("ordinal") == ordinal]
    elif re.match(r"^(?:выбираю|беру|мне подходит|остановлюсь на)\s+", normalized):
        matches = [f for f in options if f["text"].strip().casefold() in normalized]
    else:
        return None
    return matches[0] if len(matches) == 1 else None


def record_buyer_business_output(*, node, scenario_id, extracted_values, business_update):
    from ai_seller_core.dialog.tool_executor import current_buyer_business_run
    from ai_seller_core.persistence.safe_json import project_ai_data

    run = current_buyer_business_run()
    if run is None:
        return
    update = business_update or {}
    old_parameters = dict(run.safe_context.get("parameters", {}))
    inherited_selection = bool(run.safe_context.get("selection")) and not any(
        item.get("kind") == "selection" for item in run.operations
    )
    run.parameter_labels.update(
        {
            field.key: field.description or field.key.replace("_", " ")
            for field in node.extraction_schema
        }
    )
    if (
        update.get("new_need")
        and (old_parameters or run.safe_context.get("description"))
        and not any(item.get("kind") == "new_need" for item in run.operations)
    ):
        run.need_id = _business_id(run, "new-need")
        run.safe_context = {
            "need_id": run.need_id,
            "description": "",
            "parameters": {},
            "shown_options": [],
            "selection": [],
        }
        run.operations.append({"kind": "new_need", "need_id": run.need_id})
        inherited_selection = False
        if run.proposal is not None:
            # Preparation can precede the final structured new_need update in one turn.
            # Preserve the old inquiry's proposal rather than moving its history.
            run.proposal.update(
                id=_business_id(run, "new-need-proposal"),
                need_id=run.need_id,
                base_hash=None,
                base_revision=0,
                base_valid=False,
                unchanged=False,
                revision=1,
                expires_at=datetime.now(UTC) + timedelta(minutes=30),
            )
    parameters = dict(run.safe_context.get("parameters", {}))
    for key, value in extracted_values.items():
        if key not in {f.key for f in node.extraction_schema}:
            continue
        parameters[key] = project_ai_data(value)
        fact = _business_fact(
            run, kind=f"parameter:{key}", text=f"{key}: {value}", parameters={key: value}
        )
        run.operations.append(fact)
    run.safe_context["parameters"] = parameters
    if parameters != old_parameters:
        run.safe_context["shown_options"] = []
    if inherited_selection and parameters != old_parameters:
        run.safe_context["selection"] = []
        run.operations.append({"kind": "clear_selection", "need_id": run.need_id})
        if run.proposal is not None and run.proposal["items"]:
            run.proposal = None
    question_only = (
        update.get("question_topics")
        and not update.get("new_need")
        and not extracted_values
        and bool(run.safe_context.get("description"))
    )
    if update.get("need") and not question_only and _business_need_is_safe(update["need"]):
        run.safe_context["description"] = project_ai_data(update["need"])
        run.operations.append(
            _business_fact(run, kind="description", text=update["need"], origin="ai")
        )
    for topic in update.get("question_topics", []):
        run.operations.append(_business_fact(run, kind="question", text=topic))
    offered = update.get("offered_product_ids", [])
    if offered and all(product_id in run.catalog_cards for product_id in offered):
        # A separate, server-rendered list defines stable positions for the buyer.
        run.operations.append(
            {
                "kind": "offer",
                "need_id": run.need_id,
                "product_ids": list(dict.fromkeys(offered))[:5],
            }
        )


async def _buyer_run_binding(db, run):
    dialog = await db.scalar(
        select(DialogSession).where(
            DialogSession.id == run.session_id,
            DialogSession.project_id == run.project_id,
            DialogSession.state == "active",
            DialogSession.reopen_count == run.generation,
            DialogSession.release_id == run.release_id,
            DialogSession.lease_fence == run.lease_fence,
            DialogSession.lease_owner == run.lease_owner,
            DialogSession.lease_until > func.clock_timestamp(),
        )
    )
    if dialog is None or dialog.customer_record_id is None:
        raise CustomerCollectionError(
            409, "lead_preparation_context_stale", "Buyer context is stale"
        )
    customer = await db.get(Customer, dialog.customer_record_id)
    provider, _, sender = dialog.customer_id.partition(":")
    identity = await db.scalar(
        select(CustomerIdentity).where(
            CustomerIdentity.project_id == run.project_id,
            CustomerIdentity.customer_id == customer.id,
            CustomerIdentity.channel_type == provider,
            CustomerIdentity.id == sender
            if provider == "website"
            else CustomerIdentity.external_user_id == sender,
        )
    )
    if identity is None:
        raise CustomerCollectionError(
            409, "lead_preparation_context_stale", "Buyer identity is stale"
        )
    return dialog, customer, identity


async def stage_lead_preparation(db, *, run, arguments):
    _require_transaction(db)
    from ai_seller_core.persistence import catalog_search
    from ai_seller_core.persistence.application_models import LeadProposal

    if not _business_need_is_safe(arguments["need"]):
        raise CustomerCollectionError(
            422, "lead_need_invalid", "Commercial terms must come from the catalog"
        )
    dialog, customer, identity = await _buyer_run_binding(db, run)
    if arguments.get("new_need") and not any(
        item.get("kind") == "new_need" for item in run.operations
    ):
        run.need_id = _business_id(run, "new-need")
        run.safe_context = {
            "need_id": run.need_id,
            "description": arguments["need"],
            "parameters": {},
            "shown_options": [],
            "selection": [],
        }
        run.operations.append({"kind": "new_need", "need_id": run.need_id})
    if not await customer_collection_ready(
        db, project_id=run.project_id, customer_id=customer.id, identity_id=identity.id
    ):
        raise CustomerCollectionError(
            409, "customer_collection_not_ready", "Contact form is required"
        )
    items = []
    selected = run.safe_context.get("selection", [])
    selected_ids = {f["parameters"].get("product_id") for f in selected}
    for item in arguments["items"]:
        from ai_seller_core.persistence.price_service import CatalogUploadError

        try:
            card = await catalog_search.get_product(
                db, run.project_id, item["product_id"], tool=True
            )
        except CatalogUploadError:
            raise CustomerCollectionError(
                409, "lead_product_unavailable", "Catalog source is unavailable"
            ) from None
        if card is None:
            raise CustomerCollectionError(
                422, "lead_product_invalid", "Catalog item is unavailable"
            )
        explicit = _business_explicit_product_choice(run.message, card.get("name", ""))
        if item["product_id"] not in selected_ids and not (
            explicit and len(card.get("name", "")) >= 4
        ):
            raise CustomerCollectionError(
                409, "lead_selection_required", "Please clarify the selected option"
            )
        if explicit and item["product_id"] not in selected_ids:
            fact = _business_fact(
                run,
                kind="selection",
                text=card["name"],
                parameters={"product_id": card["id"]},
            )
            run.operations.append(fact)
            run.safe_context["selection"] = [
                *run.safe_context.get("selection", []),
                _business_ai_option(fact),
            ]
        items.append(
            {
                "product_id": card["id"],
                "quantity": item["quantity"],
                "product_snapshot": _business_commercial_card(card),
            }
        )
    previous = await db.scalar(
        select(LeadProposal).where(
            LeadProposal.project_id == run.project_id,
            LeadProposal.session_id == run.session_id,
            LeadProposal.dialog_generation == run.generation,
            LeadProposal.status == "pending",
        )
    )
    if previous is not None and previous.need_id != run.need_id:
        previous = None
    content = {
        "need": arguments["need"],
        "items": items,
        "parameters": run.safe_context.get("parameters", {}),
        "contact_revision": customer.revision,
    }
    digest = sha256(json.dumps(content, sort_keys=True, default=str).encode()).hexdigest()
    confirmed = await db.scalar(
        select(LeadProposal)
        .where(
            LeadProposal.project_id == run.project_id,
            LeadProposal.session_id == run.session_id,
            LeadProposal.dialog_generation == run.generation,
            LeadProposal.need_id == run.need_id,
            LeadProposal.status == "confirmed",
        )
        .order_by(LeadProposal.created_at.desc())
        .limit(1)
    )
    if confirmed is not None and (
        confirmed.need == content["need"]
        and confirmed.items == content["items"]
        and confirmed.parameters == content["parameters"]
    ):
        run.proposal = None
        return {
            "proposal_id": confirmed.id,
            "revision": confirmed.revision,
            "status": "confirmed",
            "expires_at": confirmed.expires_at.isoformat(),
        }
    unchanged = (
        previous is not None
        and previous.content_hash == digest
        and previous.expires_at > datetime.now(UTC)
        and previous.question_suspended_at is None
    )
    proposal_id = previous.id if previous is not None else _business_id(run, "proposal")
    revision = previous.revision if unchanged else (previous.revision + 1 if previous else 1)
    expires_at = previous.expires_at if unchanged else datetime.now(UTC) + timedelta(minutes=30)
    run.proposal = {
        **content,
        "id": proposal_id,
        "revision": revision,
        "content_hash": digest,
        "expires_at": expires_at,
        "customer_id": customer.id,
        "identity_id": identity.id,
        "collection_id": customer.active_collection_id,
        "private_buyer_snapshot": {
            "profile": dict(customer.profile or {}),
            "collection_id": customer.active_collection_id,
        },
        "source_node_id": run.node_id,
        "source_scenario_id": run.scenario_id,
        "unchanged": unchanged,
        "base_hash": previous.content_hash if previous else None,
        "base_revision": previous.revision if previous else 0,
        "base_valid": previous is not None
        and previous.expires_at > datetime.now(UTC)
        and previous.question_suspended_at is None,
    }
    return {
        "proposal_id": proposal_id,
        "revision": revision,
        "status": "pending",
        "expires_at": expires_at.isoformat(),
    }


def _business_commercial_card(card):
    from ai_seller_core.persistence.safe_json import project_ai_data

    fields = {
        "id",
        "sku",
        "name",
        "brand",
        "unit",
        "price",
        "currency",
        "availability",
        "stock",
        "in_stock",
        "attributes",
        "description",
        "as_of",
        "freshness",
        "source_id",
        "last_seen_import_id",
        "authoritative_fields",
        "version",
        "min_order_quantity",
        "package_multiple",
    }
    return project_ai_data({key: value for key, value in card.items() if key in fields})


def _business_price_line(card, quantity=None):
    from ai_seller_core.dialog.source_answers import safe_label

    name = safe_label(card.get("name") or "Позиция каталога")
    price = card.get("price")
    if isinstance(price, dict):
        currency = price.get("currency") or card.get("currency")
        price = price.get("amount", price.get("value"))
    else:
        currency = card.get("currency")
    cost = (
        f"{price} {currency or ''}".strip() if price is not None else "стоимость требует уточнения"
    )
    availability = card.get("availability", card.get("stock"))
    if isinstance(availability, dict):
        availability = availability.get("status", availability.get("quantity"))
    state = (
        f"остаток: {availability}"
        if availability is not None
        else "наличие/свободное время требует уточнения"
    )
    if card.get("in_stock") is False:
        state = "нет в наличии; " + state
    amount = f", количество: {quantity}" if quantity is not None else ""
    return f"{name}{amount} — {cost}; {state}"


def build_buyer_business_messages(run):
    from ai_seller_core.persistence.safe_json import redact_sensitive_data

    if run is None:
        return []
    messages = []
    offers = [operation for operation in run.operations if operation.get("kind") == "offer"]
    if offers:
        offer = offers[-1]
        cards = [run.catalog_cards[value] for value in offer["product_ids"]]
        message = {
            "id": str(uuid4()),
            "source": "business_options",
            "cards": cards,
            "text": "Подходящие варианты из каталога:\n"
            + "\n".join(
                f"{index}. {_business_price_line(card)}" for index, card in enumerate(cards, 1)
            )
            + "\nКакой вариант вам подходит?",
        }
        messages.append(message)
    draft = run.proposal
    if draft is not None:
        content = {key: draft[key] for key in ("need", "items", "contact_revision")}
        content["parameters"] = dict(run.safe_context.get("parameters", {}))
        draft["parameters"] = content["parameters"]
        digest = sha256(json.dumps(content, sort_keys=True, default=str).encode()).hexdigest()
        draft["unchanged"] = draft.get("base_hash") == digest and draft.get("base_valid", False)
        draft["content_hash"] = digest
        draft["revision"] = draft.get("base_revision", 0) + (0 if draft["unchanged"] else 1)
        if not draft["unchanged"]:
            lines = [redact_sensitive_data(draft["need"], mask_personal_data=True)]
            lines.extend(
                _business_price_line(item["product_snapshot"], item["quantity"])
                for item in draft["items"]
            )
            if draft["parameters"]:
                lines.append(
                    redact_sensitive_data(
                        "; ".join(
                            f"{run.parameter_labels.get(key, key.replace('_', ' '))}: {value}"
                            for key, value in draft["parameters"].items()
                        ),
                        mask_personal_data=True,
                    )
                )
            if not draft["items"]:
                lines.append(
                    "Стоимость и доступное время требуют уточнения, если не подтверждены "
                    "источником."
                )
            message = {
                "id": str(uuid4()),
                "source": "lead_confirmation",
                "proposal_id": draft["id"],
                "revision": draft["revision"],
                "text": "Подготовил предварительный итог:\n"
                + "\n".join(lines)
                + "\nСоздать заявку с этими данными? Ответьте отдельным сообщением «Да» или «Нет». "
                "Если хотите что-то уточнить — напишите вопрос.",
            }
            draft["presentation_message_id"] = message["id"]
            draft["presentation_text"] = message["text"]
            messages.append(message)
    run.rendered_messages = messages
    return messages


async def validate_buyer_business_proposal(db, *, run):
    if run is None or run.proposal is None:
        return
    draft = run.proposal
    customer = await db.scalar(
        select(Customer)
        .where(
            Customer.id == draft["customer_id"],
            Customer.project_id == run.project_id,
        )
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    if (
        customer is None
        or customer.revision != draft["contact_revision"]
        or customer.active_collection_id != draft["collection_id"]
    ):
        run.proposal = None


@_private_contact_storage
async def persist_buyer_business_run(db, *, run, turn):
    import secrets

    from ai_seller_core.core.secret_store import encrypt_secret
    from ai_seller_core.persistence.application_models import CustomerNeed, LeadProposal
    from ai_seller_core.persistence.models import DialogVariable

    if run is None or turn.duplicate or turn.inbound_message is None:
        return
    _require_transaction(db)
    dialog = await db.get(DialogSession, run.session_id)
    if (
        dialog is None
        or dialog.project_id != run.project_id
        or dialog.reopen_count != run.generation
        or dialog.release_id != run.release_id
    ):
        raise CustomerCollectionError(
            409, "lead_preparation_context_stale", "Buyer context is stale"
        )
    if not run.operations and (run.proposal is None or run.proposal["unchanged"]):
        return
    active = await db.scalar(
        select(CustomerNeed)
        .where(
            CustomerNeed.project_id == run.project_id,
            CustomerNeed.session_id == run.session_id,
            CustomerNeed.dialog_generation == run.generation,
            CustomerNeed.status == "active",
        )
        .with_for_update()
    )
    new_need = active is not None and active.id != run.need_id
    if new_need:
        active.status = "closed"
        await db.flush()
        # Old inquiry parameters must not reappear via the global variable mirror.
        keys = set(active.parameters) - set(run.safe_context.get("parameters", {}))
        if keys:
            from sqlalchemy import delete

            await db.execute(
                delete(DialogVariable).where(
                    DialogVariable.project_id == run.project_id,
                    DialogVariable.session_id == run.session_id,
                    DialogVariable.key.in_(keys),
                )
            )
            dialog.variables = {
                key: value for key, value in (dialog.variables or {}).items() if key not in keys
            }
        active = None
    if active is None:
        active = CustomerNeed(
            id=run.need_id,
            project_id=run.project_id,
            customer_id=dialog.customer_record_id,
            session_id=run.session_id,
            dialog_generation=run.generation,
            status="active",
            parameters={},
            facts=[],
            description="",
        )
        db.add(active)
    previous_parameters = dict(active.parameters or {})
    facts = [dict(value) for value in active.facts or []]
    for operation in run.operations:
        if operation.get("need_id") != run.need_id or operation.get("kind") in {
            "new_need",
            "offer",
        }:
            continue
        if operation["kind"] == "clear_selection":
            for previous in facts:
                if previous.get("kind") == "selection":
                    previous["superseded"] = True
            continue
        fact = dict(operation)
        fact["source_messages"] = [
            {"session_id": run.session_id, "message_id": turn.inbound_message.id}
        ]
        if fact["kind"].startswith("parameter:") or fact["kind"] in {"description", "selection"}:
            for older in facts:
                if older.get("kind") == fact["kind"]:
                    older["superseded"] = True
        facts.append(fact)
    for message in getattr(run, "rendered_messages", []):
        if message["source"] != "business_options":
            continue
        for ordinal, card in enumerate(message["cards"], 1):
            fact = _business_fact(
                run,
                kind="option",
                text=str(card.get("name") or "Позиция каталога"),
                origin="ai",
                parameters={
                    "product_id": card["id"],
                    "ordinal": ordinal,
                    "commercial_terms": _business_price_line(card),
                },
            )
            fact["source_messages"] = [{"session_id": run.session_id, "message_id": message["id"]}]
            fact["criteria_hash"] = _business_criteria_hash(run.safe_context.get("parameters", {}))
            facts.append(fact)
    active.parameters = dict(run.safe_context.get("parameters", {}))
    active.description = str(
        run.safe_context.get("description") or active.description or run.message
    )[:4000]
    active.facts = facts
    active.revision = (active.revision or 0) + 1
    await db.flush()
    pending = (
        await db.scalars(
            select(LeadProposal)
            .where(
                LeadProposal.project_id == run.project_id,
                LeadProposal.session_id == run.session_id,
                LeadProposal.status == "pending",
            )
            .with_for_update()
        )
    ).all()
    draft = run.proposal
    for proposal in pending:
        if (
            proposal.dialog_generation != run.generation
            or proposal.need_id != run.need_id
            or (draft is None and previous_parameters != active.parameters)
        ):
            proposal.status = "expired"
    await db.flush()
    if draft is None or draft["unchanged"]:
        return
    proposal = await db.get(LeadProposal, draft["id"])
    if proposal is None:
        proposal = LeadProposal(id=draft["id"], project_id=run.project_id)
        db.add(proposal)
    token = secrets.token_urlsafe(24)
    for key in (
        "customer_id",
        "identity_id",
        "collection_id",
        "need",
        "items",
        "parameters",
        "content_hash",
        "contact_revision",
        "private_buyer_snapshot",
        "expires_at",
        "source_node_id",
        "source_scenario_id",
        "presentation_message_id",
        "presentation_text",
        "revision",
    ):
        setattr(proposal, key, draft[key])
    proposal.need_id, proposal.session_id = active.id, run.session_id
    proposal.channel_id, proposal.dialog_generation = dialog.channel_id, run.generation
    proposal.source_inbox_id, proposal.status = run.inbox_id, "pending"
    proposal.question_presented_at = None
    proposal.question_suspended_at = None
    proposal.presentation_transport = None
    proposal.action_token_hash = sha256(token.encode()).hexdigest()
    proposal.action_token_encrypted = encrypt_secret(
        token, context=_proposal_secret_context(proposal)
    )
    await db.flush()


def _proposal_secret_context(proposal):
    return f"lead-proposal:{proposal.project_id}:{proposal.id}:{proposal.revision}"


def lead_proposal_actions(proposal):
    from ai_seller_core.core.secret_store import decrypt_secret

    token = decrypt_secret(
        proposal.action_token_encrypted, context=_proposal_secret_context(proposal)
    )
    return [
        {"id": "confirm", "label": "Подтвердить заявку", "payload": f"lc:{token}"},
        {"id": "reject", "label": "Отказаться", "payload": f"lr:{token}"},
    ]


async def lead_proposal_delivery(db, *, dialog, content):
    from ai_seller_core.persistence.application_models import LeadProposal

    proposal = await db.get(LeadProposal, content.get("proposal_id"))
    if (
        proposal is None
        or proposal.project_id != dialog.project_id
        or proposal.session_id != dialog.id
        or proposal.customer_id != dialog.customer_record_id
        or proposal.dialog_generation != dialog.reopen_count
        or dialog.state != "active"
        or proposal.status != "pending"
        or proposal.revision != content.get("revision")
        or proposal.expires_at <= datetime.now(UTC)
        or proposal.question_suspended_at is not None
    ):
        return None
    customer = await db.get(Customer, proposal.customer_id)
    if customer is None or customer.revision != proposal.contact_revision:
        return None
    return lead_proposal_actions(proposal)


async def read_customer_business_state(db, *, principal, project_id, customer_id):
    from ai_seller_core.persistence.application_models import CustomerNeed, LeadProposal

    needs = (
        await db.scalars(
            select(CustomerNeed)
            .where(
                CustomerNeed.project_id == project_id,
                CustomerNeed.customer_id == customer_id,
                CustomerNeed.session_id.in_(visible_dialog_ids(principal, project_id=project_id)),
            )
            .order_by(CustomerNeed.created_at, CustomerNeed.id)
        )
    ).all()
    summary = {
        key: []
        for key in (
            "needs",
            "additional_questions",
            "shown_options",
            "selections",
            "confirmed_results",
        )
    }
    keys = {"id", "need_id", "origin", "text", "parameters", "source_messages", "source_options"}
    for need in needs:
        facts = []
        for fact in need.facts:
            if fact.get("superseded"):
                continue
            if fact.get("kind") == "option":
                references = fact.get("source_messages", [])
                message = (
                    await db.get(ChatMessage, references[0]["message_id"]) if references else None
                )
                if (
                    message is None
                    or message.project_id != project_id
                    or message.session_id != need.session_id
                    or message.delivery_status not in {"sent", "delivered", "read"}
                ):
                    continue
            facts.append(fact)
        projected = [{key: value for key, value in fact.items() if key in keys} for fact in facts]
        summary["needs"].append(
            {
                "id": need.id,
                "status": need.status,
                "description": need.description,
                "revision": need.revision,
                "facts": projected,
            }
        )
        for fact, value in zip(facts, projected, strict=True):
            target = {
                "question": "additional_questions",
                "option": "shown_options",
                "selection": "selections",
            }.get(fact["kind"])
            if target:
                summary[target].append(value)
    proposals = (
        await db.scalars(
            select(LeadProposal)
            .where(
                LeadProposal.project_id == project_id,
                LeadProposal.customer_id == customer_id,
                LeadProposal.session_id.in_(visible_dialog_ids(principal, project_id=project_id)),
            )
            .order_by(LeadProposal.created_at, LeadProposal.id)
        )
    ).all()
    prepared = []
    customer = await db.get(Customer, customer_id)
    for proposal in proposals:
        confirmed_lead = await db.scalar(
            select(Lead).where(Lead.project_id == project_id, Lead.proposal_id == proposal.id)
        )
        if confirmed_lead is not None:
            proof = (confirmed_lead.request_data or {}).get("confirmation", {})
            summary["confirmed_results"].append(
                {
                    "id": confirmed_lead.id,
                    "need_id": proposal.need_id,
                    "origin": "confirmation",
                    "text": proof.get("need", proposal.need),
                    "parameters": {
                        "lead_id": confirmed_lead.id,
                        "proposal_id": proposal.id,
                        "revision": proposal.revision,
                        "method": proof.get("method"),
                    },
                    "source_messages": [
                        {"session_id": proposal.session_id, "message_id": value}
                        for value in (
                            proof.get("question_message_id"),
                            proof.get("answer_message_id"),
                        )
                        if value
                    ],
                    "source_options": [],
                }
            )
        dialog = await db.get(DialogSession, proposal.session_id)
        stale = (
            proposal.expires_at <= datetime.now(UTC)
            or dialog.state != "active"
            or dialog.reopen_count != proposal.dialog_generation
            or customer is None
            or customer.revision != proposal.contact_revision
        )
        prepared.append(
            {
                "id": proposal.id,
                "revision": proposal.revision,
                "status": "expired" if stale and proposal.status == "pending" else proposal.status,
                "session_id": proposal.session_id,
                "expires_at": proposal.expires_at,
                "need": proposal.need,
                "items": proposal.items,
                "lead_id": confirmed_lead.id if confirmed_lead else None,
                "confirmation_state": lead_confirmation_state(proposal),
            }
        )
    return {"summary": summary, "prepared_results": prepared}


def buyer_business_variables(run, variables, snapshot):
    declared = set()

    def collect(value):
        if isinstance(value, dict):
            if value.get("type") == "llm":
                declared.update(
                    field["key"]
                    for field in value.get("extraction_schema", [])
                    if isinstance(field, dict) and isinstance(field.get("key"), str)
                )
            for item in value.values():
                collect(item)
        elif isinstance(value, list):
            for item in value:
                collect(item)

    collect(snapshot)
    return {
        **{key: value for key, value in variables.items() if key not in declared},
        **dict(run.safe_context.get("parameters", {})),
    }


async def read_buyer_lead_proposal(db, *, context, proposal_id):
    from ai_seller_core.persistence.application_models import LeadProposal

    await load_buyer_collection(db, context)
    proposal = await db.scalar(
        select(LeadProposal).where(
            LeadProposal.id == proposal_id,
            LeadProposal.project_id == context.project_id,
            LeadProposal.customer_id == context.customer_id,
            LeadProposal.identity_id == context.identity_id,
            LeadProposal.session_id == context.session_id,
            LeadProposal.channel_id == context.channel_id,
            LeadProposal.dialog_generation == context.dialog_generation,
        )
    )
    if proposal is None:
        raise LookupError("Lead proposal not found")
    dialog = await db.get(DialogSession, context.session_id)
    message = await db.get(ChatMessage, proposal.presentation_message_id)
    if (
        message is None
        or message.project_id != context.project_id
        or message.session_id != dialog.id
    ):
        raise LookupError("Lead proposal not found")
    actions = await lead_proposal_delivery(
        db, dialog=dialog, content={"proposal_id": proposal.id, "revision": proposal.revision}
    )
    return {
        "proposal_id": proposal.id,
        "revision": proposal.revision,
        "status": "expired"
        if (
            actions is None
            and proposal.status == "pending"
            and proposal.question_suspended_at is None
        )
        else proposal.status,
        "need": proposal.need,
        "items": proposal.items,
        "parameters": proposal.parameters,
        "expires_at": proposal.expires_at,
        "confirmation_state": lead_confirmation_state(proposal),
        "lead_id": await db.scalar(
            select(Lead.id).where(
                Lead.project_id == proposal.project_id, Lead.proposal_id == proposal.id
            )
        ),
        "question": proposal.presentation_text,
        "actions": actions or [],
    }


def protect_lead_action_event(event, *, event_type):
    """Keep callback capabilities out of durable incoming text and AI projections."""
    import re

    result = {key: value for key, value in event.items() if key != "lead_action"}
    value = result.get("text")
    if not isinstance(value, str):
        return result
    pattern = r"(?<![A-Za-z0-9_-])(lc|lr):([A-Za-z0-9_-]{32})(?![A-Za-z0-9_-])"
    match = re.fullmatch(pattern, value)
    if match:
        result["lead_action"] = {
            "kind": "confirm" if match[1] == "lc" else "reject",
            "token_hash": sha256(match[2].encode()).hexdigest(),
            "transport": event_type,
        }
    result["text"] = re.sub(pattern, "[lead action]", value)
    return result


def _business_need_is_safe(value):
    import re

    return not re.search(
        r"[₽$€]|\b(?:руб(?:лей|ля)?|RUB|USD|EUR)\b|"
        r"(?:цена|стоимость|price|cost)\s*[:=]?\s*\d|"
        r"в наличии|забронирован|записан[аоы]?\b|свободн[аоы]\b",
        value,
        re.IGNORECASE,
    )


def _business_criteria_hash(parameters):
    return sha256(json.dumps(parameters, sort_keys=True, default=str).encode()).hexdigest()


def _business_explicit_product_choice(message, name):
    import re

    value = message.strip().casefold()
    if "?" in value or len(name.strip()) < 4:
        return False
    if re.search(r"\b(?:не|нет|not|no|don't|dont)\b", value):
        return False
    return (
        bool(
            re.match(
                r"^(?:беру|выбираю|мне подходит|остановлюсь на|хочу купить|куплю|"
                r"choose|i choose|i want to buy|i will take|i'll take)\s+",
                value,
            )
        )
        and name.strip().casefold() in value
    )


def _business_ai_option(fact):
    result = {
        key: value
        for key, value in fact.items()
        if key in {"id", "need_id", "origin", "text", "source_messages", "source_options"}
    }
    result["parameters"] = {
        key: value
        for key, value in fact.get("parameters", {}).items()
        if key in {"product_id", "ordinal"}
    }
    return result


def normalize_lead_answer(text):
    """Only whole, trimmed Russian commands; never infer intent from a phrase."""
    if not isinstance(text, str):
        return None
    return {"да": "confirm", "нет": "reject"}.get(text.strip().casefold())


def lead_confirmation_state(proposal):
    if proposal.status != "pending":
        return "consumed" if proposal.status in {"confirmed", "cancelled"} else "expired"
    if proposal.expires_at <= datetime.now(UTC):
        return "expired"
    if proposal.question_suspended_at is not None:
        return "suspended"
    return "active" if proposal.question_presented_at is not None else "awaiting_presentation"


def _lead_receipt(proposal, *, lead_id=None, reason=None):
    return {
        "proposal_id": proposal.id if proposal is not None else None,
        "revision": proposal.revision if proposal is not None else None,
        "status": proposal.status if proposal is not None else "not_current",
        "lead_id": lead_id,
        "reason": reason,
    }


async def record_lead_question_delivery(db, *, dialog, message, transport):
    from ai_seller_core.persistence.application_models import LeadProposal

    if message.content.get("source") != "lead_confirmation":
        return
    proposal = await db.scalar(
        select(LeadProposal)
        .where(
            LeadProposal.project_id == dialog.project_id,
            LeadProposal.session_id == dialog.id,
            LeadProposal.presentation_message_id == message.id,
            LeadProposal.revision == message.content.get("revision"),
            LeadProposal.dialog_generation == dialog.reopen_count,
            LeadProposal.status == "pending",
        )
        .with_for_update()
    )
    if (
        proposal is not None
        and dialog.state == "active"
        and proposal.question_suspended_at is None
        and proposal.question_presented_at is None
        and proposal.expires_at > datetime.now(UTC)
    ):
        proposal.question_presented_at = datetime.now(UTC)
        proposal.presentation_transport = transport


async def _lead_binding(db, context):
    from types import SimpleNamespace

    return await _buyer_run_binding(
        db,
        SimpleNamespace(
            project_id=context.project_id,
            session_id=context.session_id,
            generation=context.lease.dialog_generation
            if hasattr(context.lease, "dialog_generation")
            else (await db.get(DialogSession, context.session_id)).reopen_count,
            release_id=context.release_id,
            lease_fence=context.lease.fence,
            lease_owner=context.lease.owner,
        ),
    )


async def _lead_current_terms(db, proposal):
    """Lock authoritative rows until the same transaction consumes the decision."""
    from ai_seller_core.persistence import catalog_search
    from ai_seller_core.persistence.catalog_models import CatalogSource
    from ai_seller_core.persistence.catalog_pipeline_models import CatalogSettings
    from ai_seller_core.persistence.price_service import CatalogUploadError

    if not proposal.items:
        return []
    await db.scalar(
        select(CatalogSettings)
        .where(CatalogSettings.project_id == proposal.project_id)
        .with_for_update()
    )
    sources = (
        await db.scalars(
            select(CatalogSource)
            .where(
                CatalogSource.project_id == proposal.project_id,
                CatalogSource.is_authoritative.is_(True),
            )
            .with_for_update()
        )
    ).all()
    if not sources:
        return None
    ids = sorted({item["product_id"] for item in proposal.items})
    await db.scalars(
        select(Product)
        .where(Product.project_id == proposal.project_id, Product.id.in_(ids))
        .order_by(Product.id)
        .with_for_update()
    )
    current = []
    for item in proposal.items:
        try:
            card = await catalog_search.get_product(
                db, proposal.project_id, item["product_id"], tool=True
            )
        except CatalogUploadError:
            return None
        if card is None:
            return None
        current.append(
            {
                "product_id": item["product_id"],
                "quantity": item["quantity"],
                "product_snapshot": _business_commercial_card(card),
            }
        )
    return current


def _lead_refresh(proposal, *, context, event, items):
    """Same selection, new authoritative terms and new question; old Yes is spent."""
    import secrets

    from ai_seller_core.core.secret_store import encrypt_secret
    from ai_seller_core.dialog.tool_executor import BuyerBusinessRun

    run = BuyerBusinessRun(
        project_id=proposal.project_id,
        session_id=proposal.session_id,
        inbox_id=event.id,
        release_id=context.release_id,
        generation=proposal.dialog_generation,
        lease_fence=context.lease.fence,
        lease_owner=context.lease.owner,
        message="",
        inbound_message_id=str(uuid4()),
        need_id=proposal.need_id,
        safe_context={"parameters": dict(proposal.parameters)},
    )
    run.proposal = {
        "id": proposal.id,
        "need": proposal.need,
        "items": items,
        "contact_revision": proposal.contact_revision,
        "base_revision": proposal.revision,
        "base_valid": False,
        "base_hash": proposal.content_hash,
    }
    rendered = build_buyer_business_messages(run)
    draft = run.proposal
    proposal.items = items
    proposal.content_hash = draft["content_hash"]
    proposal.revision = draft["revision"]
    # The new ChatMessage must be flushed before changing this scoped FK.
    proposal.presentation_text = draft["presentation_text"]
    proposal.question_presented_at = None
    proposal.question_suspended_at = None
    proposal.presentation_transport = None
    proposal.expires_at = datetime.now(UTC) + timedelta(minutes=30)
    nonce = secrets.token_urlsafe(24)
    proposal.action_token_hash = sha256(nonce.encode()).hexdigest()
    proposal.action_token_encrypted = encrypt_secret(
        nonce, context=_proposal_secret_context(proposal)
    )
    return rendered


async def _consume_lead_action(
    db, *, context, event, expected_revision=None, proposal_id=None, answer_message_id=None
):
    from ai_seller_core.persistence.application_models import LeadProposal
    from ai_seller_core.persistence.models import Agent, AgentRelease, OutboxMessage

    dialog, customer, identity = await _lead_binding(db, context)
    customer = await db.scalar(
        select(Customer)
        .where(Customer.id == customer.id, Customer.project_id == context.project_id)
        .with_for_update()
        .execution_options(populate_existing=True)
    )
    callback = event.normalized_event.get("lead_action")
    kind = (
        callback.get("kind")
        if isinstance(callback, dict)
        else (
            None
            if event.normalized_event.get("is_forwarded")
            else normalize_lead_answer(event.normalized_event.get("text"))
        )
    )
    base = select(LeadProposal).where(
        LeadProposal.project_id == context.project_id,
        LeadProposal.session_id == dialog.id,
        LeadProposal.customer_id == customer.id,
        LeadProposal.identity_id == identity.id,
        LeadProposal.channel_id == dialog.channel_id,
        LeadProposal.dialog_generation == dialog.reopen_count,
    )
    if proposal_id is not None:
        base = base.where(LeadProposal.id == proposal_id)
    if callback:
        base = base.where(LeadProposal.action_token_hash == callback.get("token_hash"))
    proposal = await db.scalar(
        base.order_by(LeadProposal.created_at.desc(), LeadProposal.id.desc())
        .limit(1)
        .with_for_update()
    )
    if proposal is None:
        return (_lead_receipt(None, reason="lead_action_not_current"), []) if callback else None
    if expected_revision is not None and expected_revision != proposal.revision:
        raise CustomerCollectionError(409, "lead_revision_conflict", "Proposal revision is stale")
    question = await db.get(ChatMessage, proposal.presentation_message_id)
    if question is None or question.created_at > event.received_at:
        return (_lead_receipt(None, reason="lead_question_not_presented"), []) if kind else None

    # Pause before handing any follow-up back to the ordinary scenario. This is
    # durable even if its model call crashes; a later Yes cannot consume this ask.
    if kind is None:
        if event.received_at >= question.created_at:
            proposal.question_suspended_at = proposal.question_suspended_at or event.received_at
        return None
    active_release = await db.scalar(
        select(Agent.active_release_id)
        .join(AgentRelease, AgentRelease.agent_id == Agent.id)
        .where(AgentRelease.id == dialog.release_id, AgentRelease.project_id == dialog.project_id)
    )
    if active_release != dialog.release_id:
        return _lead_receipt(None, reason="lead_context_stale"), []
    remote_id = await db.scalar(
        select(OutboxMessage.remote_message_id).where(
            OutboxMessage.project_id == dialog.project_id,
            OutboxMessage.chat_message_id == question.id,
        )
    )
    reply_to = event.normalized_event.get(
        "reply_to_message_id", event.normalized_event.get("reply_to_external_message_id")
    )
    if reply_to is not None and reply_to not in {question.id, remote_id}:
        if callback:
            return _lead_receipt(None, reason="lead_reply_context_mismatch"), []
        proposal.question_suspended_at = proposal.question_suspended_at or event.received_at
        return None
    newer_output = await db.scalar(
        select(ChatMessage.id)
        .where(
            ChatMessage.project_id == dialog.project_id,
            ChatMessage.session_id == dialog.id,
            ChatMessage.role.in_(("assistant", "operator")),
            ChatMessage.created_at > question.created_at,
            ChatMessage.created_at <= event.received_at,
            ChatMessage.delivery_status.in_(("sent", "delivered", "read")),
            func.coalesce(ChatMessage.content["source"].as_string(), "").not_in(
                (
                    "lead_confirmation_result",
                    "lead_preview",
                    "lead_confirmation",
                )
            ),
        )
        .limit(1)
    )
    if newer_output is not None or proposal.question_suspended_at is not None:
        if newer_output is not None:
            proposal.question_suspended_at = proposal.question_suspended_at or event.received_at
        if callback:
            return _lead_receipt(None, reason="lead_confirmation_suspended"), []
        return None
    if proposal.status in {"confirmed", "cancelled"}:
        expected_kind = "confirm" if proposal.status == "confirmed" else "reject"
        if kind != expected_kind:
            if not callback:
                proposal.question_suspended_at = proposal.question_suspended_at or event.received_at
            return (
                (_lead_receipt(None, reason="lead_action_already_consumed"), [])
                if callback
                else None
            )
        lead_id = await db.scalar(
            select(Lead.id).where(
                Lead.project_id == proposal.project_id, Lead.proposal_id == proposal.id
            )
        )
        return _lead_receipt(proposal, lead_id=lead_id), []

    if proposal.status != "pending" or proposal.expires_at <= datetime.now(UTC):
        if proposal.status == "pending":
            proposal.status = "expired"
        return _lead_receipt(proposal, reason="lead_proposal_expired"), []
    if proposal.presentation_transport != "buyer_widget" and not await lead_preview_complete(
        db, proposal=proposal, received_at=event.received_at
    ):
        return _lead_receipt(None, reason="lead_preview_not_delivered"), []
    # A valid nonce proves that the specific button was delivered, including
    # the small race in which its provider ACK has not yet been persisted.
    if proposal.question_presented_at is None and callback:
        proposal.question_presented_at = event.received_at
        proposal.presentation_transport = "callback_capability"
    if proposal.question_presented_at is None or event.received_at < proposal.question_presented_at:
        return _lead_receipt(None, reason="lead_question_not_presented"), []
    if kind == "reject":
        proposal.status = "cancelled"
        proposal.accepted_action_source = "button" if callback else "text"
        proposal.accepted_action_id = event.id
        project = await db.get(Project, dialog.project_id)
        db.add(
            AuditLog(
                account_id=project.account_id,
                project_id=project.id,
                actor_id=None,
                system_actor="buyer_confirmation",
                action="lead.proposal.cancelled",
                entity_type="lead_proposal",
                entity_id=proposal.id,
                diff={
                    "proposal_id": proposal.id,
                    "revision": str(proposal.revision),
                    "method": proposal.accepted_action_source,
                    "inbox_event_id": event.id,
                },
            )
        )
        return _lead_receipt(proposal), []
    if (
        customer.revision != proposal.contact_revision
        or customer.active_collection_id != proposal.collection_id
        or customer.consent_status != "accepted"
        or not await customer_collection_ready(
            db, project_id=dialog.project_id, customer_id=customer.id, identity_id=identity.id
        )
    ):
        proposal.status = "expired"
        return _lead_receipt(proposal, reason="lead_contacts_or_consent_changed"), []
    current = await _lead_current_terms(db, proposal)
    if current is None:
        proposal.status = "expired"
        return _lead_receipt(proposal, reason="lead_conditions_unavailable"), []
    if current != proposal.items:
        messages = _lead_refresh(proposal, context=context, event=event, items=current)
        return _lead_receipt(proposal, reason="lead_conditions_changed"), messages

    now = datetime.now(UTC)
    mode = "button" if callback else "text"
    proposal.accepted_action_source = mode
    proposal.accepted_action_id = event.id
    lead_id = str(uuid4())
    confirmation = {
        "proposal_id": proposal.id,
        "need_id": proposal.need_id,
        "revision": proposal.revision,
        "generation": proposal.dialog_generation,
        "identity_id": identity.id,
        "channel_id": proposal.channel_id,
        "session_id": dialog.id,
        "method": mode,
        "action_label": "Подтвердить заявку" if callback else "Да",
        "question_text": proposal.presentation_text,
        "question_message_id": question.id,
        "question_presented_at": proposal.question_presented_at.isoformat(),
        "presentation_transport": proposal.presentation_transport,
        "answer_inbox_id": event.id,
        "answer_message_id": answer_message_id,
        "answer_provider_event_id": event.provider_event_id,
        "answer_received_at": event.received_at.isoformat(),
        "accepted_at": now.isoformat(),
        "reply_to_message_id": reply_to,
        "content_hash": proposal.content_hash,
        "need": proposal.need,
        "parameters": dict(proposal.parameters),
        "items": list(proposal.items),
    }
    lead = Lead(
        id=lead_id,
        project_id=proposal.project_id,
        session_id=dialog.id,
        customer_id=customer.id,
        proposal_id=proposal.id,
        idempotency_key=f"lead-confirmation:{proposal.id}",
        status="new",
        revision=1,
        customer_confirmed=True,
        consent_given=True,
        request_data={
            "confirmation": confirmation,
            "buyer_snapshot": {
                **proposal.private_buyer_snapshot,
                "consent_version": customer.consent_version,
                "consent_collection_id": proposal.collection_id,
            },
        },
    )
    db.add(lead)
    await db.flush()
    for item in proposal.items:
        db.add(
            LeadItem(
                project_id=proposal.project_id,
                lead_id=lead.id,
                product_id=item["product_id"],
                quantity=Decimal(item["quantity"]),
                product_snapshot=dict(item["product_snapshot"]),
            )
        )
    proposal.status, proposal.confirmed_at = "confirmed", now
    project = await db.get(Project, dialog.project_id)
    db.add(
        AuditLog(
            account_id=project.account_id,
            project_id=project.id,
            actor_id=None,
            system_actor="buyer_confirmation",
            action="lead.customer_confirmed",
            entity_type="lead",
            entity_id=lead.id,
            diff={
                "proposal_id": proposal.id,
                "revision": str(proposal.revision),
                "method": mode,
                "inbox_event_id": event.id,
            },
        )
    )
    return _lead_receipt(proposal, lead_id=lead.id), []


async def _commit_lead_exchange(db, *, context, event, receipt, rendered, answer_message_id):
    from ai_seller_core.dialog.session_service import MessageInput, OutboundIntent, commit_turn
    from ai_seller_core.dialog.settings import (
        DialogSettingsV1,
        outbound_delay_seconds,
        split_outbound_texts,
    )
    from ai_seller_core.persistence.application_models import LeadProposal
    from ai_seller_core.persistence.dialog_settings_service import get_active_dialog_settings

    dialog = await db.get(DialogSession, context.session_id)
    if rendered:
        settings = await get_active_dialog_settings(db, project_id=context.project_id)
        split_settings = DialogSettingsV1.model_validate(settings.settings).outbound_splitting
        pieces = []
        for original in rendered:
            chunks = split_outbound_texts((original["text"],), split_settings)
            pieces.extend(
                {**original, "id": str(uuid4()), "source": "lead_preview", "text": chunk}
                for chunk in chunks[:-1]
            )
            pieces.append({**original, "text": chunks[-1]})
    else:
        status = receipt["status"]
        text = (
            f"Заявка создана. Номер: {receipt['lead_id']}."
            if status == "confirmed"
            else "Подготовленный итог отменён. Можем продолжить подбор."
            if status == "cancelled"
            else "Этот итог больше не действует. Нужно подготовить и показать актуальный итог."
        )
        pieces = [{"id": str(uuid4()), "source": "lead_confirmation_result", "text": text}]
    pending = event.normalized_event.get("customer_pending")
    root_id = pending["root_id"] if isinstance(pending, dict) else event.id
    guard = {
        "generation": dialog.reopen_count,
        "release_id": context.release_id,
        "cursor_id": root_id,
    }
    outgoing = tuple(
        MessageInput(
            id=piece["id"],
            role="assistant",
            trusted_business_text=True,
            content={
                **{
                    key: piece[key] for key in ("source", "proposal_id", "revision") if key in piece
                },
                "text": piece["text"],
                "dialog_context": guard,
            },
        )
        for piece in pieces
    )
    available_at = datetime.now(UTC)
    intents = []
    for index, piece in enumerate(pieces):
        intents.append(
            OutboundIntent(
                payload={
                    "text": piece["text"],
                    **(
                        {
                            "lead_confirmation": {
                                "proposal_id": piece["proposal_id"],
                                "revision": piece["revision"],
                            }
                        }
                        if piece["source"] == "lead_confirmation"
                        else {}
                    ),
                },
                idempotency_key=f"lead-ack:{event.id}:{index}",
                correlation_id=event.correlation_id,
                available_at=available_at,
            )
        )
        if rendered:
            delay = outbound_delay_seconds(
                split_settings, text=piece["text"], seed=f"{event.id}:{index}"
            )
            available_at += timedelta(seconds=delay, microseconds=1)
    await commit_turn(
        db,
        lease=context.lease,
        inbound=MessageInput(
            id=answer_message_id,
            role="user",
            external_message_id=event.normalized_event.get("external_message_id"),
            content={
                "source": "lead_confirmation_answer",
                "text": event.normalized_event.get("text", ""),
                "proposal_id": receipt["proposal_id"],
                "revision": receipt["revision"],
            },
        ),
        outbound=outgoing,
        outbox=intents,
        correlation_id=event.correlation_id,
        update_llm_cursor=False,
    )
    if rendered:
        row = await db.get(LeadProposal, receipt["proposal_id"])
        row.presentation_message_id = pieces[-1]["id"]
    # A durable backend fact, independent of the model's outcome/End node. The
    # next legitimate scenario input reads its safe business projection.
    if receipt["status"] in {"confirmed", "cancelled"}:
        dialog.variables = {
            **(dialog.variables or {}),
            "lead_confirmation": {
                key: receipt[key] for key in ("proposal_id", "revision", "status", "lead_id")
            },
        }
    event.status = "processed"
    event.processed_at = datetime.now(UTC)
    event.last_error = None
    event.session_id = dialog.id
    event.normalized_event = {
        **event.normalized_event,
        "lead_receipt": receipt,
        "customer_pending": {"root_id": root_id},
    }
    root = await db.get(InboxEvent, root_id)
    if root is None or root.project_id != context.project_id:
        raise CustomerCollectionError(409, "lead_context_stale", "Input cursor is stale")
    root.normalized_event = {
        **root.normalized_event,
        "customer_cursor": customer_pending_context(dialog),
    }
    await enqueue_customer_pending_event(db, dialog=dialog)
    await db.flush()


@_private_contact_storage
async def process_buyer_lead_input(db, *, context, event, expected_revision=None, proposal_id=None):
    """The one trusted consumer for authenticated Inbox and website commands."""
    from ai_seller_core.persistence.application_models import LeadProposal
    from ai_seller_core.persistence.session_lease import release_session_lease

    _require_transaction(db)
    dialog = await db.get(DialogSession, context.session_id)
    current_proposal = await db.scalar(
        select(LeadProposal.id)
        .where(
            LeadProposal.project_id == context.project_id,
            LeadProposal.session_id == dialog.id,
            LeadProposal.dialog_generation == dialog.reopen_count,
        )
        .limit(1)
    )
    if current_proposal is not None:
        last_closed_at = await customer_context_closed_at(db, dialog=dialog)
        earlier = await db.scalar(
            select(InboxEvent.id)
            .where(
                InboxEvent.project_id == context.project_id,
                InboxEvent.channel_id == dialog.channel_id,
                InboxEvent.id != event.id,
                InboxEvent.normalized_event["customer_id"].as_string() == dialog.customer_id,
                InboxEvent.normalized_event["external_chat_id"].as_string()
                == dialog.external_chat_id,
                InboxEvent.status.in_(("received", "queued", "processing")),
                True if last_closed_at is None else InboxEvent.received_at > last_closed_at,
                or_(
                    InboxEvent.received_at < event.received_at,
                    (InboxEvent.received_at == event.received_at) & (InboxEvent.id < event.id),
                ),
            )
            .limit(1)
        )
        if earlier is not None:
            # Only order the current confirmation context; an abandoned input
            # from a closed dialog must never block a new inquiry.
            raise CustomerCollectionError(
                409, "lead_input_pending", "Earlier buyer event is pending"
            )
    answer_id = str(uuid4())
    outcome = await _consume_lead_action(
        db,
        context=context,
        event=event,
        expected_revision=expected_revision,
        proposal_id=proposal_id,
        answer_message_id=answer_id,
    )
    if outcome is None:
        return None
    receipt, rendered = outcome
    if receipt["status"] == "not_current":
        event.status, event.last_error = "ignored", receipt["reason"]
        event.processed_at = datetime.now(UTC)
        event.session_id = dialog.id
        await release_session_lease(db, lease=context.lease)
    else:
        await _commit_lead_exchange(
            db,
            context=context,
            event=event,
            receipt=receipt,
            rendered=rendered,
            answer_message_id=answer_id,
        )
    return receipt


async def _buyer_lead_command_scope(db, *, context, proposal_id):
    from ai_seller_core.persistence.application_models import LeadProposal

    await load_buyer_collection(db, context, for_update=True)
    row = await db.scalar(
        select(LeadProposal)
        .where(
            LeadProposal.id == proposal_id,
            LeadProposal.project_id == context.project_id,
            LeadProposal.customer_id == context.customer_id,
            LeadProposal.identity_id == context.identity_id,
            LeadProposal.session_id == context.session_id,
            LeadProposal.channel_id == context.channel_id,
            LeadProposal.dialog_generation == context.dialog_generation,
        )
        .with_for_update()
    )
    if row is None:
        raise CustomerCollectionError(404, "lead_proposal_not_found", "Proposal not found")
    return row


def _lead_payload(payload):
    match = re.fullmatch(r"(lc|lr):([A-Za-z0-9_-]{32})", payload)
    if match is None:
        raise CustomerCollectionError(422, "validation_error", "Invalid buyer action")
    return match[1], sha256(match[2].encode()).hexdigest()


@_private_contact_storage
async def submit_buyer_lead_action(
    db, *, context, proposal_id, payload, expected_revision, idempotency_key
):
    from ai_seller_core.jobs.inbox import ingest_channel_event

    row = await _buyer_lead_command_scope(db, context=context, proposal_id=proposal_id)
    kind, token_hash = _lead_payload(payload)

    async def apply():
        if row.revision != expected_revision:
            raise CustomerCollectionError(
                409, "lead_revision_conflict", "Proposal revision is stale"
            )
        if not hmac.compare_digest(row.action_token_hash, token_hash):
            raise CustomerCollectionError(
                409, "lead_action_not_current", "Action is no longer current"
            )
        dialog = await db.get(DialogSession, context.session_id)
        if dialog.state != "active":
            raise CustomerCollectionError(409, "lead_context_stale", "Dialog is closed")
        bound = await open_or_resume_session(
            db,
            project_id=context.project_id,
            channel_id=context.channel_id,
            customer_id=dialog.customer_id,
            external_chat_id=context.external_chat_id,
            worker_id="buyer_lead_command",
            lease_seconds=60,
        )
        if bound is None:
            raise CustomerCollectionError(409, "lead_dialog_busy", "Dialog is currently busy")
        command_id = sha256(f"{proposal_id}:{idempotency_key}".encode()).hexdigest()
        ingested = await ingest_channel_event(
            db,
            project_id=context.project_id,
            channel_id=context.channel_id,
            provider_event_id=f"buyer-lead:{command_id}",
            event_type="buyer_action",
            normalized_event={
                "customer_id": dialog.customer_id,
                "external_chat_id": context.external_chat_id,
                "external_message_id": f"buyer-lead:{command_id}",
                "text": payload,
            },
            correlation_id=str(uuid4()),
        )
        event = await db.get(InboxEvent, ingested.event_id)
        result = await process_buyer_lead_input(
            db,
            context=bound,
            event=event,
            expected_revision=expected_revision,
            proposal_id=proposal_id,
        )
        if result is None or result["status"] == "not_current":
            raise CustomerCollectionError(
                409, "lead_action_not_current", "Action is no longer current"
            )
        return result

    result, _ = await execute_idempotently(
        db,
        scope=f"buyer-lead:{context.project_id}:{context.identity_id}",
        operation=f"lead.action:{proposal_id}",
        key=idempotency_key,
        request_data={"kind": kind, "token_hash": token_hash},
        action=apply,
    )
    return result


@_private_contact_storage
async def acknowledge_buyer_lead_presentation(
    db, *, context, proposal_id, payload, expected_revision, idempotency_key
):
    """Widget receipt of the complete server preview; this never creates a Lead."""
    row = await _buyer_lead_command_scope(db, context=context, proposal_id=proposal_id)
    _, token_hash = _lead_payload(payload)

    async def apply():
        dialog = await db.get(DialogSession, context.session_id)
        if row.revision != expected_revision:
            raise CustomerCollectionError(
                409, "lead_revision_conflict", "Proposal revision is stale"
            )
        if (
            row.status != "pending"
            or row.expires_at <= datetime.now(UTC)
            or row.question_suspended_at is not None
            or dialog.state != "active"
            or not hmac.compare_digest(row.action_token_hash, token_hash)
        ):
            raise CustomerCollectionError(
                409, "lead_action_not_current", "Action is no longer current"
            )
        if row.question_presented_at is None:
            row.question_presented_at = datetime.now(UTC)
            row.presentation_transport = "buyer_widget"
        return _lead_receipt(row)

    result, _ = await execute_idempotently(
        db,
        scope=f"buyer-lead:{context.project_id}:{context.identity_id}",
        operation=f"lead.presented:{proposal_id}",
        key=idempotency_key,
        request_data={"token_hash": token_hash},
        action=apply,
    )
    return result


def _lead_confirmation_projection(row):
    if row.proposal_id is None or not row.customer_confirmed:
        return None
    proof = (row.request_data or {}).get("confirmation")
    if not isinstance(proof, dict) or proof.get("proposal_id") != row.proposal_id:
        return None
    public = {
        "proposal_id",
        "need_id",
        "revision",
        "generation",
        "identity_id",
        "channel_id",
        "session_id",
        "method",
        "action_label",
        "question_text",
        "question_message_id",
        "question_presented_at",
        "presentation_transport",
        "answer_inbox_id",
        "answer_message_id",
        "answer_received_at",
        "accepted_at",
        "reply_to_message_id",
        "content_hash",
        "need",
        "parameters",
        "items",
    }
    return {key: value for key, value in proof.items() if key in public}


async def lead_preview_complete(db, *, proposal, received_at=None):
    from ai_seller_core.persistence.models import OutboxMessage

    rows = (
        await db.execute(
            select(ChatMessage.delivery_status, OutboxMessage.updated_at)
            .join(
                OutboxMessage,
                (OutboxMessage.project_id == ChatMessage.project_id)
                & (OutboxMessage.chat_message_id == ChatMessage.id),
            )
            .where(
                ChatMessage.project_id == proposal.project_id,
                ChatMessage.session_id == proposal.session_id,
                ChatMessage.content["source"].as_string() == "lead_preview",
                ChatMessage.content["proposal_id"].as_string() == proposal.id,
                ChatMessage.content["revision"].as_integer() == proposal.revision,
            )
        )
    ).all()
    return all(
        status in {"sent", "delivered", "read"} and (received_at is None or shown_at <= received_at)
        for status, shown_at in rows
    )
