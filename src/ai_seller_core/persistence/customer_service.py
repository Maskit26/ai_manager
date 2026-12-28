"""Resolve project-scoped channel identities without matching personal data."""

from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession

from ai_seller_core.persistence.entitlements_service import customer_capacity_limit
from ai_seller_core.persistence.models import (
    Channel,
    Customer,
    CustomerIdentity,
    DialogSession,
    Project,
)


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
