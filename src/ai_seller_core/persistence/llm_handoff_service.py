from __future__ import annotations

from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal

from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from ai_seller_core.dialog.provider_errors import (
    LLMProviderAmbiguousError,
    LLMProviderCallError,
)
from ai_seller_core.persistence.billing_models import (
    DancoinTransaction,
    Subscription,
    UsageRecord,
)
from ai_seller_core.persistence.billing_service import (
    claim_dancoin_reservation,
    release_reservation,
    reserve_dancoin,
)
from ai_seller_core.persistence.entitlements_service import check_access
from ai_seller_core.persistence.models import Project
from ai_seller_core.persistence.usage_service import record_llm_usage_and_settle

__all__ = [
    "LLMHandoffResult",
    "LLMProviderAmbiguousError",
    "LLMProviderCallError",
    "LLMOperationAlreadyCompletedError",
    "LLMProviderResult",
    "run_llm_handoff",
]


class LLMOperationAlreadyCompletedError(LLMProviderCallError):
    """The operation is already settled; do not invoke the provider again."""


@dataclass(frozen=True)
class LLMProviderResult[ResponseT]:
    response: ResponseT
    input_tokens: int
    output_tokens: int


@dataclass(frozen=True)
class LLMHandoffResult[ResponseT]:
    response: ResponseT
    usage_record: UsageRecord
    settlement: DancoinTransaction | None


class LLMBillingPeriodError(RuntimeError):
    """Raised when an LLM call has no active subscription billing period."""


async def run_llm_handoff[ResponseT](
    session_factory: async_sessionmaker[AsyncSession],
    *,
    provider_call: Callable[[], Awaitable[LLMProviderResult[ResponseT]]],
    account_id: str | None,
    project_id: str,
    operation_id: str,
    maximum_cost: Decimal,
    model_id: str,
    price_version: int,
    period_start: datetime | None = None,
    period_end: datetime | None = None,
    usage_metric: str = "llm_calls",
    persist_response: Callable[[AsyncSession, ResponseT], Awaitable[None]] | None = None,
    before_reserve: Callable[[AsyncSession], Awaitable[None]] | None = None,
) -> LLMHandoffResult[ResponseT]:
    """Reserve funds, call the provider outside a transaction, and settle usage."""
    async with session_factory() as db:
        async with db.begin():
            if before_reserve is not None:
                await before_reserve(db)
            if account_id is None:
                project = await db.get(Project, project_id)
                if project is None:
                    raise LookupError(f"Project {project_id!r} does not exist")
                account_id = project.account_id
            existing = await db.scalar(
                select(UsageRecord).where(UsageRecord.idempotency_key == operation_id)
            )
            if existing is not None:
                raise LLMOperationAlreadyCompletedError(
                    f"LLM operation {operation_id!r} is already completed"
                )
            entitlement = await check_access(
                db,
                account_id=account_id,
                action="llm_call",
                project_id=project_id,
            )
            if entitlement.current_period_start is not None:
                period_start = entitlement.current_period_start
                period_end = entitlement.current_period_end
            elif entitlement.subscription_status is not None:
                subscription = await db.scalar(
                    select(Subscription)
                    .where(
                        Subscription.account_id == account_id,
                        Subscription.status.in_(
                            ("trial", "active", "grace_period", "parking")
                        ),
                    )
                    .with_for_update()
                )
                if subscription is not None:
                    period_start = subscription.current_period_start
                    period_end = subscription.current_period_end
            if period_start is None:
                raise LLMBillingPeriodError(
                    "An active subscription billing period is required for LLM usage"
                )
            await reserve_dancoin(
                db,
                account_id=account_id,
                operation_id=operation_id,
                amount=maximum_cost,
                allow_zero=maximum_cost == 0,
            )
            await claim_dancoin_reservation(
                db,
                account_id=account_id,
                operation_id=operation_id,
            )

    try:
        provider_result = await provider_call()
    except LLMProviderCallError:
        async with session_factory() as db:
            async with db.begin():
                await release_reservation(
                    db,
                    account_id=account_id,
                    operation_id=operation_id,
                )
        raise

    async with session_factory() as db:
        async with db.begin():
            usage_record, settlement = await record_llm_usage_and_settle(
                db,
                account_id=account_id,
                project_id=project_id,
                operation_id=operation_id,
                input_tokens=provider_result.input_tokens,
                output_tokens=provider_result.output_tokens,
                model_id=model_id,
                price_version=price_version,
                period_start=period_start,
                period_end=period_end,
                metric=usage_metric,
            )
            if persist_response is not None:
                await persist_response(db, provider_result.response)

    return LLMHandoffResult(
        response=provider_result.response,
        usage_record=usage_record,
        settlement=settlement,
    )
