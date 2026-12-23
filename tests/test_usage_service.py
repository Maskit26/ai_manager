import asyncio
import hashlib
import io
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from pydantic import ValidationError
from sqlalchemy import delete, func, insert, select, text, update
from sqlalchemy.exc import DBAPIError
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine

from ai_seller_core.core.config import Settings
from ai_seller_core.dialog.embedding_provider import EmbeddingResult
from ai_seller_core.dialog.provider_errors import LLMProviderAmbiguousError
from ai_seller_core.dialog.provider_service import run_billed_embedding_call
from ai_seller_core.persistence.application_models import UsageCounter
from ai_seller_core.persistence.billing_models import (
    DancoinBalance,
    DancoinReservation,
    DancoinTransaction,
    LlmModel,
    Subscription,
    TariffPlan,
    UsageRecord,
)
from ai_seller_core.persistence.billing_service import (
    IdempotencyConflictError,
    InsufficientDancoinError,
    InvalidReservationStateError,
    ReservationAlreadyClaimedError,
    grant_dancoin,
    reconcile_expired_reservations,
    release_reservation,
    reserve_dancoin,
    timeout_reservation,
)
from ai_seller_core.persistence.entitlements_service import (
    EntitlementAccessError,
    check_access,
)
from ai_seller_core.persistence.llm_handoff_service import (
    LLMOperationAlreadyCompletedError,
    LLMProviderCallError,
    LLMProviderResult,
    run_llm_handoff,
)
from ai_seller_core.persistence.models import Account, Project
from ai_seller_core.persistence.usage_service import (
    PricingConfigurationError,
    calculate_llm_cost,
    record_llm_usage_and_settle,
)

ROOT = Path(__file__).resolve().parents[1]


def _price_model() -> LlmModel:
    return LlmModel(
        id="unit-price-model",
        model_id="test-provider/model",
        version=1,
        name="Unit test model",
        is_active=True,
        input_price_per_1k=Decimal("1.00000000"),
        output_price_per_1k=Decimal("2.00000000"),
        long_context_threshold_tokens=100,
        long_context_input_price_per_1k=Decimal("3.00000000"),
        long_context_output_price_per_1k=Decimal("4.00000000"),
    )


def test_calculate_llm_cost_uses_version_threshold_and_ceil_rounding() -> None:
    model = _price_model()

    assert calculate_llm_cost(
        model,
        input_tokens=100,
        output_tokens=1000,
    ) == Decimal("2.10")
    assert calculate_llm_cost(
        model,
        input_tokens=101,
        output_tokens=1000,
    ) == Decimal("4.31")
    assert calculate_llm_cost(
        model,
        input_tokens=1,
        output_tokens=0,
    ) == Decimal("0.01")
    assert calculate_llm_cost(
        model,
        input_tokens=0,
        output_tokens=0,
    ) == Decimal("0.00")


def test_calculate_llm_cost_rejects_float_rates_and_incomplete_long_context_price() -> None:
    model = _price_model()
    model.long_context_output_price_per_1k = None

    with pytest.raises(PricingConfigurationError):
        calculate_llm_cost(model, input_tokens=101, output_tokens=1)

    model.input_price_per_1k = 1.0
    with pytest.raises(PricingConfigurationError):
        calculate_llm_cost(model, input_tokens=1, output_tokens=1)


def alembic_config() -> Config:
    config = Config(str(ROOT / "alembic.ini"), output_buffer=io.StringIO())
    config.set_main_option("script_location", str(ROOT / "migrations"))
    return config


def test_usage_record_counter_and_settlement_postgresql() -> None:
    try:
        database_url = Settings().database_url.get_secret_value()
    except ValidationError as error:
        if any(
            item["loc"] == ("database_url",) and item["type"] == "missing"
            for item in error.errors()
        ):
            pytest.skip("Configure DATABASE_URL for PostgreSQL usage tests")
        raise

    async def verify() -> None:
        schema = f"test_usage_{uuid4().hex}"
        bootstrap_engine = create_async_engine(database_url)
        schema_created = False
        engine = None
        account_id = str(uuid4())
        project_id = str(uuid4())
        foreign_account_id = str(uuid4())
        foreign_project_id = str(uuid4())
        plan_id = str(uuid4())
        subscription_id = str(uuid4())
        period_start = datetime(2026, 11, 1, tzinfo=UTC)
        period_end = datetime(2026, 12, 1, tzinfo=UTC)
        now = datetime.now(UTC)

        async def in_transaction(operation):
            async with AsyncSession(engine, expire_on_commit=False) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    return await operation(db)

        async def read_one(statement):
            return await in_transaction(lambda db: db.scalar(statement))

        async def reserve(operation_id: str, amount: Decimal, expires_at=None) -> None:
            async def operation(db: AsyncSession) -> None:
                await reserve_dancoin(
                    db,
                    account_id=account_id,
                    operation_id=operation_id,
                    amount=amount,
                    expires_at=expires_at,
                )

            await in_transaction(operation)

        async def record(
            operation_id: str,
            input_tokens: int,
            output_tokens: int,
            project_id_override: str | None = None,
        ):
            return await in_transaction(
                lambda db: record_llm_usage_and_settle(
                    db,
                    account_id=account_id,
                    project_id=project_id if project_id_override is None else project_id_override,
                    operation_id=operation_id,
                    input_tokens=input_tokens,
                    output_tokens=output_tokens,
                    model_id="test-provider/model",
                    price_version=1,
                    period_start=period_start,
                    period_end=period_end,
                )
            )

        try:
            async with bootstrap_engine.begin() as connection:
                await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
            schema_created = True
            engine = create_async_engine(
                database_url,
                pool_size=4,
                max_overflow=0,
                connect_args={"server_settings": {"search_path": schema}},
            )
            session_factory = async_sessionmaker(engine, expire_on_commit=False)

            async with engine.begin() as connection:

                def upgrade(sync_connection) -> None:
                    config = alembic_config()
                    config.attributes["connection"] = sync_connection
                    command.upgrade(config, "head")

                await connection.run_sync(upgrade)
                await connection.execute(
                    insert(Account),
                    {
                        "id": account_id,
                        "status": "active",
                    },
                )
                await connection.execute(
                    insert(Project),
                    {
                        "id": project_id,
                        "account_id": account_id,
                        "locale": "ru",
                        "timezone": "UTC",
                        "settings": {},
                        "status": "active",
                    },
                )
                await connection.execute(
                    insert(Account),
                    {
                        "id": foreign_account_id,
                        "status": "active",
                    },
                )
                await connection.execute(
                    insert(Project),
                    {
                        "id": foreign_project_id,
                        "account_id": foreign_account_id,
                        "locale": "ru",
                        "timezone": "UTC",
                        "settings": {},
                        "status": "active",
                    },
                )
                await connection.execute(
                    insert(TariffPlan),
                    {
                        "id": plan_id,
                        "code": f"usage-test-{plan_id}",
                        "version": 1,
                        "name": "Usage test",
                        "is_active": True,
                        "included_agents": 1,
                        "max_agents": 1,
                        "features": {
                            "llm_calls_enabled": True,
                            "catalog_import_enabled": True,
                            "knowledge_base_enabled": False,
                            "multi_channel_enabled": False,
                        },
                        "limits": {},
                    },
                )
                await connection.execute(
                    insert(Subscription),
                    {
                        "id": subscription_id,
                        "account_id": account_id,
                        "tariff_plan_id": plan_id,
                        "status": "active",
                        "current_period_start": now - timedelta(days=1),
                        "current_period_end": now + timedelta(days=30),
                        "snapshot": {
                            "schema_version": 1,
                            "features": {
                                "llm_calls_enabled": True,
                                "catalog_import_enabled": True,
                                "knowledge_base_enabled": False,
                                "multi_channel_enabled": False,
                            },
                            "limits": {},
                            "included_agents": 1,
                            "max_agents": 1,
                        },
                    },
                )
                await connection.execute(
                    insert(LlmModel),
                    {
                        "id": "test-provider-model-v1",
                        "model_id": "test-provider/model",
                        "version": 1,
                        "name": "Test model",
                        "is_active": True,
                        "input_price_per_1k": Decimal("1.00000000"),
                        "output_price_per_1k": Decimal("0.50000000"),
                        "long_context_threshold_tokens": 100,
                        "long_context_input_price_per_1k": Decimal("2.00000000"),
                        "long_context_output_price_per_1k": Decimal("3.00000000"),
                    },
                )

            await in_transaction(
                lambda db: grant_dancoin(
                    db,
                    account_id=account_id,
                    reference="usage-test-grant",
                    amount=Decimal("10.00"),
                )
            )
            with pytest.raises(LookupError, match="Project not found"):
                await record(
                    "cross-tenant-llm-call",
                    1,
                    1,
                    project_id_override=foreign_project_id,
                )
            await reserve("llm-call-1", Decimal("5.00"))

            first_record, first_settlement = await record("llm-call-1", 101, 10)
            assert first_record.dancoin_cost == Decimal("0.24")
            assert first_record.input_tokens == 101
            assert first_record.output_tokens == 10
            assert first_record.project_id == project_id
            assert first_settlement is not None
            assert first_settlement.type == "settle"
            assert first_settlement.amount == Decimal("-0.24")
            assert first_settlement.balance_after == Decimal("9.76")

            repeated_record, repeated_settlement = await record("llm-call-1", 101, 10)
            assert repeated_record.id == first_record.id
            assert repeated_settlement is not None
            assert repeated_settlement.id == first_settlement.id
            with pytest.raises(IdempotencyConflictError):
                await record("llm-call-1", 101, 11)

            assert await read_one(
                select(UsageCounter.value).where(
                    UsageCounter.project_id == project_id,
                    UsageCounter.period_start == period_start,
                    UsageCounter.metric == "llm_calls",
                )
            ) == Decimal("1.000000")

            await reserve("llm-call-2", Decimal("1.00"))
            second_record, _ = await record("llm-call-2", 100, 100)
            assert second_record.dancoin_cost == Decimal("0.15")
            assert await read_one(
                select(UsageCounter.value).where(
                    UsageCounter.project_id == project_id,
                    UsageCounter.period_start == period_start,
                    UsageCounter.metric == "llm_calls",
                )
            ) == Decimal("2.000000")

            await reserve("llm-call-rollback", Decimal("0.50"))

            class RollbackRequested(Exception):
                pass

            with pytest.raises(RollbackRequested):
                async with AsyncSession(engine, expire_on_commit=False) as db:
                    async with db.begin():
                        await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                        await record_llm_usage_and_settle(
                            db,
                            account_id=account_id,
                            project_id=project_id,
                            operation_id="llm-call-rollback",
                            input_tokens=100,
                            output_tokens=100,
                            model_id="test-provider/model",
                            price_version=1,
                            period_start=period_start,
                            period_end=period_end,
                        )
                        raise RollbackRequested()
            assert await read_one(select(func.count()).select_from(UsageRecord)) == 2
            assert await read_one(
                select(UsageCounter.value).where(
                    UsageCounter.project_id == project_id,
                    UsageCounter.period_start == period_start,
                    UsageCounter.metric == "llm_calls",
                )
            ) == Decimal("2.000000")
            rollback_reservation = await read_one(
                select(DancoinReservation).where(
                    DancoinReservation.operation_id == "llm-call-rollback"
                )
            )
            assert rollback_reservation is not None
            assert rollback_reservation.status == "reserved"

            expired_at = datetime.now(UTC) - timedelta(seconds=1)
            await reserve("llm-call-late", Decimal("1.00"), expires_at=expired_at)
            assert (
                await in_transaction(
                    lambda db: reconcile_expired_reservations(
                        db,
                        now=datetime.now(UTC),
                    )
                )
                == 1
            )
            assert (
                await read_one(
                    select(DancoinReservation.status).where(
                        DancoinReservation.operation_id == "llm-call-late"
                    )
                )
                == "timeout_charged"
            )
            late_record, correction = await record("llm-call-late", 101, 10)
            assert late_record.dancoin_cost == Decimal("0.24")
            assert correction is not None
            assert correction.type == "adjustment"
            assert correction.amount == Decimal("0.76")

            await reserve("llm-call-zero-late", Decimal("0.25"), expires_at=expired_at)
            await in_transaction(
                lambda db: timeout_reservation(
                    db,
                    account_id=account_id,
                    operation_id="llm-call-zero-late",
                    now=datetime.now(UTC),
                )
            )
            zero_record, zero_correction = await record("llm-call-zero-late", 0, 0)
            assert zero_record.dancoin_cost == Decimal("0.00")
            assert zero_correction is not None
            assert zero_correction.amount == Decimal("0.25")

            assert await read_one(
                select(UsageCounter.value).where(
                    UsageCounter.project_id == project_id,
                    UsageCounter.period_start == period_start,
                    UsageCounter.metric == "llm_calls",
                )
            ) == Decimal("4.000000")
            assert await read_one(
                select(DancoinBalance.reserved_grant).where(DancoinBalance.account_id == account_id)
            ) == Decimal("0.50")
            assert await read_one(
                select(DancoinBalance.grant_balance).where(DancoinBalance.account_id == account_id)
            ) == Decimal("9.37")

            counter_before = await read_one(
                select(UsageCounter.value).where(
                    UsageCounter.project_id == project_id,
                    UsageCounter.period_start == period_start,
                    UsageCounter.metric == "llm_calls",
                )
            )
            usage_count_before = await read_one(select(func.count()).select_from(UsageRecord))
            duplicate_operation_id = f"parallel-duplicate-{uuid4()}"
            await reserve(duplicate_operation_id, Decimal("1.00"))
            duplicate_results = await asyncio.gather(
                record(duplicate_operation_id, 100, 100),
                record(duplicate_operation_id, 100, 100),
            )
            assert duplicate_results[0][0].id == duplicate_results[1][0].id
            assert duplicate_results[0][1].id == duplicate_results[1][1].id

            parallel_operation_ids = [f"parallel-{uuid4()}" for _ in range(2)]
            for operation_id in parallel_operation_ids:
                await reserve(operation_id, Decimal("1.00"))
            parallel_results = await asyncio.gather(
                *(record(operation_id, 100, 100) for operation_id in parallel_operation_ids)
            )
            assert len({usage_record.id for usage_record, _ in parallel_results}) == 2
            assert all(settlement is not None for _, settlement in parallel_results)
            assert await read_one(
                select(UsageCounter.value).where(
                    UsageCounter.project_id == project_id,
                    UsageCounter.period_start == period_start,
                    UsageCounter.metric == "llm_calls",
                )
            ) == counter_before + Decimal("3.000000")
            assert await read_one(select(func.count()).select_from(UsageRecord)) == (
                usage_count_before + 3
            )

            usage_record_id = first_record.id
            with pytest.raises(DBAPIError):
                await in_transaction(
                    lambda db: db.execute(
                        update(UsageRecord)
                        .where(UsageRecord.id == usage_record_id)
                        .values(quantity=Decimal("2.000000"))
                    )
                )
            with pytest.raises(DBAPIError):
                await in_transaction(
                    lambda db: db.execute(
                        delete(UsageRecord).where(UsageRecord.id == usage_record_id)
                    )
                )

            provider_calls = 0
            reserved_before_handoff = await read_one(
                select(DancoinBalance).where(DancoinBalance.account_id == account_id)
            )

            async def fake_provider_call() -> LLMProviderResult[str]:
                nonlocal provider_calls
                provider_calls += 1
                reserved = await read_one(
                    select(DancoinReservation).where(
                        DancoinReservation.operation_id == successful_operation_id
                    )
                )
                assert reserved.status == "reserved"
                assert reserved.provider_claimed_at is not None
                return LLMProviderResult(
                    response="fake response",
                    input_tokens=100,
                    output_tokens=10,
                )

            successful_operation_id = f"handoff-success-{uuid4()}"
            handoff = await run_llm_handoff(
                session_factory,
                provider_call=fake_provider_call,
                account_id=account_id,
                project_id=project_id,
                operation_id=successful_operation_id,
                maximum_cost=Decimal("1.00"),
                model_id="test-provider/model",
                price_version=1,
                period_start=period_start,
                period_end=period_end,
            )
            assert provider_calls == 1
            assert handoff.response == "fake response"
            assert handoff.usage_record.dancoin_cost == Decimal("0.11")
            assert handoff.settlement is not None
            assert handoff.settlement.type == "settle"
            settled_reservation = await read_one(
                select(DancoinReservation).where(
                    DancoinReservation.operation_id == successful_operation_id
                )
            )
            assert settled_reservation.status == "settled"
            assert settled_reservation.amount == Decimal("1.00")
            settled_balance = await read_one(
                select(DancoinBalance).where(DancoinBalance.account_id == account_id)
            )
            assert settled_balance.reserved_grant == reserved_before_handoff.reserved_grant
            assert settled_balance.reserved_purchased == reserved_before_handoff.reserved_purchased

            repeated_provider_calls = 0

            async def repeated_provider_call() -> LLMProviderResult[str]:
                nonlocal repeated_provider_calls
                repeated_provider_calls += 1
                raise AssertionError("provider must not run for an already completed operation")

            with pytest.raises(LLMOperationAlreadyCompletedError):
                await run_llm_handoff(
                    session_factory,
                    provider_call=repeated_provider_call,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=successful_operation_id,
                    maximum_cost=Decimal("1.00"),
                    model_id="test-provider/model",
                    price_version=1,
                    period_start=period_start,
                    period_end=period_end,
                )
            assert repeated_provider_calls == 0

            claimed_operation_id = f"handoff-claimed-{uuid4()}"
            claim_started = asyncio.Event()
            release_claim = asyncio.Event()
            claimed_provider_calls = 0

            async def claimed_provider_call() -> LLMProviderResult[str]:
                nonlocal claimed_provider_calls
                claimed_provider_calls += 1
                claim_started.set()
                await release_claim.wait()
                return LLMProviderResult(
                    response="claimed response",
                    input_tokens=100,
                    output_tokens=10,
                )

            first_handoff = asyncio.create_task(
                run_llm_handoff(
                    session_factory,
                    provider_call=claimed_provider_call,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=claimed_operation_id,
                    maximum_cost=Decimal("1.00"),
                    model_id="test-provider/model",
                    price_version=1,
                    period_start=period_start,
                    period_end=period_end,
                )
            )
            await claim_started.wait()
            with pytest.raises(ReservationAlreadyClaimedError):
                await run_llm_handoff(
                    session_factory,
                    provider_call=claimed_provider_call,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=claimed_operation_id,
                    maximum_cost=Decimal("1.00"),
                    model_id="test-provider/model",
                    price_version=1,
                    period_start=period_start,
                    period_end=period_end,
                )
            release_claim.set()
            await first_handoff
            assert claimed_provider_calls == 1

            async def unexpected_provider_call() -> LLMProviderResult[str]:
                nonlocal provider_calls
                provider_calls += 1
                raise AssertionError("provider must not run without sufficient balance")

            with pytest.raises(InsufficientDancoinError):
                await run_llm_handoff(
                    session_factory,
                    provider_call=unexpected_provider_call,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=f"handoff-insufficient-{uuid4()}",
                    maximum_cost=Decimal("1000.00"),
                    model_id="test-provider/model",
                    price_version=1,
                    period_start=period_start,
                    period_end=period_end,
                )
            assert provider_calls == 1

            failed_operation_id = f"handoff-provider-failure-{uuid4()}"

            async def failing_provider_call() -> LLMProviderResult[str]:
                raise LLMProviderCallError("fake provider failure")

            with pytest.raises(LLMProviderCallError):
                await run_llm_handoff(
                    session_factory,
                    provider_call=failing_provider_call,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=failed_operation_id,
                    maximum_cost=Decimal("1.00"),
                    model_id="test-provider/model",
                    price_version=1,
                    period_start=period_start,
                    period_end=period_end,
                )
            released_reservation = await read_one(
                select(DancoinReservation).where(
                    DancoinReservation.operation_id == failed_operation_id
                )
            )
            assert released_reservation.status == "released"

            ambiguous_operation_id = f"handoff-provider-ambiguous-{uuid4()}"
            ambiguous_provider_calls = 0

            async def ambiguous_provider_call() -> LLMProviderResult[str]:
                nonlocal ambiguous_provider_calls
                ambiguous_provider_calls += 1
                raise LLMProviderAmbiguousError("provider outcome is unknown")

            with pytest.raises(LLMProviderAmbiguousError):
                await run_llm_handoff(
                    session_factory,
                    provider_call=ambiguous_provider_call,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=ambiguous_operation_id,
                    maximum_cost=Decimal("1.00"),
                    model_id="test-provider/model",
                    price_version=1,
                    period_start=period_start,
                    period_end=period_end,
                )

            ambiguous_reservation = await read_one(
                select(DancoinReservation).where(
                    DancoinReservation.operation_id == ambiguous_operation_id
                )
            )
            assert ambiguous_reservation.status == "reserved"
            assert ambiguous_reservation.provider_claimed_at is not None
            claimed_at = ambiguous_reservation.provider_claimed_at

            with pytest.raises(ReservationAlreadyClaimedError):
                await run_llm_handoff(
                    session_factory,
                    provider_call=ambiguous_provider_call,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=ambiguous_operation_id,
                    maximum_cost=Decimal("1.00"),
                    model_id="test-provider/model",
                    price_version=1,
                    period_start=period_start,
                    period_end=period_end,
                )
            assert ambiguous_provider_calls == 1

            await in_transaction(
                lambda db: release_reservation(
                    db,
                    account_id=account_id,
                    operation_id="llm-call-rollback",
                )
            )
            reconciled_at = datetime.now(UTC) + timedelta(days=2)
            assert (
                await in_transaction(
                    lambda db: reconcile_expired_reservations(
                        db,
                        now=reconciled_at,
                    )
                )
                == 1
            )

            ambiguous_reservation = await read_one(
                select(DancoinReservation).where(
                    DancoinReservation.operation_id == ambiguous_operation_id
                )
            )
            assert ambiguous_reservation is not None
            assert ambiguous_reservation.status == "timeout_charged"
            assert ambiguous_reservation.provider_claimed_at is not None

            operation_digest = hashlib.sha256(ambiguous_operation_id.encode("utf-8")).hexdigest()
            timeout_reference = f"dancoin:timeout:{operation_digest}"
            timeout_charge = await read_one(
                select(DancoinTransaction).where(DancoinTransaction.reference == timeout_reference)
            )
            assert timeout_charge is not None
            assert timeout_charge.type == "timeout_charge"
            assert timeout_charge.amount == Decimal("-1.00")

            with pytest.raises(InvalidReservationStateError):
                await run_llm_handoff(
                    session_factory,
                    provider_call=ambiguous_provider_call,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=ambiguous_operation_id,
                    maximum_cost=Decimal("1.00"),
                    model_id="test-provider/model",
                    price_version=1,
                    period_start=period_start,
                    period_end=period_end,
                )
            assert ambiguous_provider_calls == 1
            assert (
                await in_transaction(
                    lambda db: reconcile_expired_reservations(
                        db,
                        now=reconciled_at,
                    )
                )
                == 0
            )

            late_usage, late_adjustment = await record(
                ambiguous_operation_id,
                101,
                10,
            )
            assert late_usage.dancoin_cost == Decimal("0.24")
            assert late_adjustment is not None
            assert late_adjustment.type == "adjustment"
            assert late_adjustment.amount == Decimal("0.76")

            adjustment_reference = f"dancoin:timeout-correction:{operation_digest}"
            adjustment_count = await read_one(
                select(func.count())
                .select_from(DancoinTransaction)
                .where(DancoinTransaction.reference == adjustment_reference)
            )
            assert adjustment_count == 1

            replayed_usage, replayed_adjustment = await record(
                ambiguous_operation_id,
                101,
                10,
            )
            assert replayed_usage.id == late_usage.id
            assert replayed_adjustment is not None
            assert replayed_adjustment.id == late_adjustment.id
            assert (
                await read_one(
                    select(func.count())
                    .select_from(DancoinTransaction)
                    .where(DancoinTransaction.reference == timeout_reference)
                )
                == 1
            )
            assert (
                await read_one(
                    select(func.count())
                    .select_from(DancoinTransaction)
                    .where(DancoinTransaction.reference == adjustment_reference)
                )
                == 1
            )

            persisted_ambiguous_reservation = await read_one(
                select(DancoinReservation).where(
                    DancoinReservation.operation_id == ambiguous_operation_id
                )
            )
            assert persisted_ambiguous_reservation.status == "timeout_charged"
            assert persisted_ambiguous_reservation.provider_claimed_at == claimed_at

            initial_entitlements = await in_transaction(
                lambda db: check_access(
                    db,
                    account_id=account_id,
                    action="llm_call",
                    project_id=project_id,
                )
            )
            concurrent_maximum = initial_entitlements.available_dancoin
            concurrent_calls = [0, 0]

            def concurrent_provider_call(index: int):
                async def call() -> LLMProviderResult[str]:
                    concurrent_calls[index] += 1
                    return LLMProviderResult(
                        response=f"fake concurrent response {index}",
                        input_tokens=100,
                        output_tokens=10,
                    )

                return call

            async def concurrent_handoff(index: int):
                return await run_llm_handoff(
                    session_factory,
                    provider_call=concurrent_provider_call(index),
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=f"handoff-concurrent-{index}-{uuid4()}",
                    maximum_cost=concurrent_maximum,
                    model_id="test-provider/model",
                    price_version=1,
                    period_start=period_start,
                    period_end=period_end,
                )

            concurrent_results = await asyncio.gather(
                concurrent_handoff(0),
                concurrent_handoff(1),
                return_exceptions=True,
            )
            failures = [result for result in concurrent_results if isinstance(result, Exception)]
            assert len(failures) == 1
            assert sum(concurrent_calls) == 1
            assert isinstance(
                failures[0],
                (EntitlementAccessError, InsufficientDancoinError),
            )
            if isinstance(failures[0], EntitlementAccessError):
                assert failures[0].code == "insufficient_dancoin"
        finally:
            try:
                if engine is not None:
                    await engine.dispose()
            finally:
                try:
                    if schema_created:
                        cleanup_engine = create_async_engine(
                            database_url,
                            pool_size=1,
                            max_overflow=0,
                        )
                        try:
                            async with cleanup_engine.begin() as connection:
                                await connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
                        finally:
                            await cleanup_engine.dispose()
                finally:
                    await bootstrap_engine.dispose()

    asyncio.run(verify())


def test_billed_embedding_call_postgresql() -> None:
    try:
        database_url = Settings().database_url.get_secret_value()
    except ValidationError as error:
        if any(
            item["loc"] == ("database_url",) and item["type"] == "missing"
            for item in error.errors()
        ):
            pytest.skip("Configure DATABASE_URL for PostgreSQL usage tests")
        raise

    async def verify() -> None:
        schema = f"test_embedding_{uuid4().hex}"
        bootstrap_engine = create_async_engine(database_url)
        schema_created = False
        engine = None
        account_id = str(uuid4())
        project_id = str(uuid4())
        plan_id = str(uuid4())
        subscription_id = str(uuid4())
        denied_account_id = str(uuid4())
        denied_project_id = str(uuid4())
        denied_subscription_id = str(uuid4())
        now = datetime.now(UTC)
        period_start = now - timedelta(days=1)
        period_end = now + timedelta(days=30)
        model_id = "test-provider/embedding"
        operation_id = f"embedding-call-{uuid4()}"
        events: list[str] = []

        async def in_transaction(operation):
            async with AsyncSession(engine, expire_on_commit=False) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    return await operation(db)

        async def read_one(statement):
            return await in_transaction(lambda db: db.scalar(statement))

        class FakeEmbeddingProvider:
            model_id = "test-provider/embedding"

            def __init__(self) -> None:
                self.calls = 0

            async def embed(self, *, texts: list[str]) -> EmbeddingResult:
                self.calls += 1
                assert texts == ["hello"]

                reservation = await read_one(
                    select(DancoinReservation).where(
                        DancoinReservation.operation_id == operation_id
                    )
                )
                assert reservation is not None
                assert reservation.status == "reserved"
                assert reservation.provider_claimed_at is not None
                events.append("reservation_claimed")

                return EmbeddingResult(vectors=((0.1,),), input_tokens=7)

        provider = FakeEmbeddingProvider()

        try:
            async with bootstrap_engine.begin() as connection:
                await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
            schema_created = True
            engine = create_async_engine(
                database_url,
                pool_size=4,
                max_overflow=0,
                connect_args={"server_settings": {"search_path": schema}},
            )
            session_factory = async_sessionmaker(engine, expire_on_commit=False)

            async with engine.begin() as connection:

                def upgrade(sync_connection) -> None:
                    config = alembic_config()
                    config.attributes["connection"] = sync_connection
                    command.upgrade(config, "head")

                await connection.run_sync(upgrade)
                await connection.execute(
                    insert(Account),
                    {"id": account_id, "status": "active"},
                )
                await connection.execute(
                    insert(Project),
                    {
                        "id": project_id,
                        "account_id": account_id,
                        "locale": "ru",
                        "timezone": "UTC",
                        "settings": {},
                        "status": "active",
                    },
                )
                features = {
                    "llm_calls_enabled": True,
                    "catalog_import_enabled": True,
                    "knowledge_base_enabled": False,
                    "multi_channel_enabled": False,
                }
                await connection.execute(
                    insert(TariffPlan),
                    {
                        "id": plan_id,
                        "code": f"embedding-test-{plan_id}",
                        "version": 1,
                        "name": "Embedding test",
                        "is_active": True,
                        "included_agents": 1,
                        "max_agents": 1,
                        "features": features,
                        "limits": {},
                    },
                )
                await connection.execute(
                    insert(Subscription),
                    {
                        "id": subscription_id,
                        "account_id": account_id,
                        "tariff_plan_id": plan_id,
                        "status": "active",
                        "current_period_start": now - timedelta(days=1),
                        "current_period_end": now + timedelta(days=30),
                        "snapshot": {
                            "schema_version": 1,
                            "features": features,
                            "limits": {},
                            "included_agents": 1,
                            "max_agents": 1,
                        },
                    },
                )
                denied_features = {**features, "llm_calls_enabled": False}
                await connection.execute(
                    insert(Account),
                    {"id": denied_account_id, "status": "active"},
                )
                await connection.execute(
                    insert(Project),
                    {
                        "id": denied_project_id,
                        "account_id": denied_account_id,
                        "locale": "ru",
                        "timezone": "UTC",
                        "settings": {},
                        "status": "active",
                    },
                )
                await connection.execute(
                    insert(Subscription),
                    {
                        "id": denied_subscription_id,
                        "account_id": denied_account_id,
                        "tariff_plan_id": plan_id,
                        "status": "active",
                        "current_period_start": now - timedelta(days=1),
                        "current_period_end": now + timedelta(days=30),
                        "snapshot": {
                            "schema_version": 1,
                            "features": denied_features,
                            "limits": {},
                            "included_agents": 1,
                            "max_agents": 1,
                        },
                    },
                )
                await connection.execute(
                    insert(LlmModel),
                    [
                        {
                            "id": "test-provider-embedding-v1",
                            "model_id": model_id,
                            "version": 1,
                            "name": "Inactive embedding price",
                            "is_active": False,
                            "input_price_per_1k": Decimal("0.25000000"),
                            "output_price_per_1k": Decimal("0.25000000"),
                            "capabilities": {
                                "embeddings": True,
                                "context_window_tokens": 100,
                            },
                        },
                        {
                            "id": "test-provider-embedding-v2",
                            "model_id": model_id,
                            "version": 2,
                            "name": "Active embedding price",
                            "is_active": True,
                            "input_price_per_1k": Decimal("1.00000000"),
                            "output_price_per_1k": Decimal("0.50000000"),
                            "capabilities": {
                                "embeddings": True,
                                "context_window_tokens": 100,
                            },
                        },
                    ],
                )

            await in_transaction(
                lambda db: grant_dancoin(
                    db,
                    account_id=account_id,
                    reference="embedding-test-grant",
                    amount=Decimal("10.00"),
                )
            )

            # The same production handoff handles a free model without a count API.
            # Only the external HTTP transport is deterministic; PostgreSQL, admission,
            # reservations, usage records and settlement use the actual implementation.
            import httpx
            from pydantic import SecretStr

            from ai_seller_core.dialog.model_contract import TokenCounterRegistry
            from ai_seller_core.dialog.openai_compatible_provider import OpenAICompatibleProvider
            from ai_seller_core.dialog.provider_service import run_billed_llm_call

            free_model_id = "test-provider/free-chat"
            free_operation_id = f"free-chat-{uuid4()}"
            free_calls = []

            async def free_transport(request: httpx.Request) -> httpx.Response:
                if request.method == "GET" and request.url.path == "/v1/models":
                    return httpx.Response(200, json={"data": [{"id": free_model_id}]})
                assert request.url.path == "/v1/chat/completions"
                free_calls.append(request)
                reservation = await read_one(
                    select(DancoinReservation).where(
                        DancoinReservation.operation_id == free_operation_id
                    )
                )
                assert reservation is not None
                assert reservation.provider_claimed_at is not None
                return httpx.Response(
                    200,
                    json={
                        "choices": [{"message": {"role": "assistant", "content": "ok"}}],
                        "usage": {"prompt_tokens": 7, "completion_tokens": 2},
                    },
                )

            async def add_free_model(db):
                db.add(
                    LlmModel(
                        model_id=free_model_id,
                        version=1,
                        name="Free chat",
                        is_active=True,
                        input_price_per_1k=Decimal("0"),
                        output_price_per_1k=Decimal("0"),
                        capabilities={"context_window_tokens": 4096},
                    )
                )

            await in_transaction(add_free_model)
            async with httpx.AsyncClient(transport=httpx.MockTransport(free_transport)) as client:
                free_provider = OpenAICompatibleProvider(
                    client=client,
                    base_url="https://provider.example/v1",
                    api_key=SecretStr("test-key"),
                    model_id=free_model_id,
                    maximum_output_tokens=16,
                    token_counter_protocol="context_budget",
                )
                counters = TokenCounterRegistry()
                counters.register(free_model_id, free_provider)
                free_kwargs = {
                    "provider": free_provider,
                    "model_id": free_model_id,
                    "price_version": None,
                    "model_settings": {},
                    "maximum_output_tokens": 16,
                    "messages": [{"role": "user", "content": "hello"}],
                    "tools": [],
                    "period_start": period_start,
                    "period_end": period_end,
                }
                free_handoff = await run_billed_llm_call(
                    session_factory,
                    counters,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=free_operation_id,
                    **free_kwargs,
                )
                assert len(free_calls) == 1
                assert free_handoff.usage_record.metric == "llm_calls"
                assert free_handoff.usage_record.input_tokens == 7
                assert free_handoff.usage_record.output_tokens == 2
                assert free_handoff.usage_record.dancoin_cost == Decimal("0")
                if free_handoff.settlement is not None:
                    assert free_handoff.settlement.amount == Decimal("0")
                with pytest.raises(Exception) as denied:
                    await run_billed_llm_call(
                        session_factory,
                        counters,
                        account_id=denied_account_id,
                        project_id=denied_project_id,
                        operation_id=f"denied-free-{uuid4()}",
                        **free_kwargs,
                    )
                assert type(denied.value).__name__ == "EntitlementAccessError"
                assert len(free_calls) == 1

            handoff = await run_billed_embedding_call(
                session_factory,
                provider=provider,
                account_id=account_id,
                project_id=project_id,
                operation_id=operation_id,
                model_id=model_id,
                price_version=None,
                texts=["hello"],
                period_start=period_start,
                period_end=period_end,
            )

            assert events == ["reservation_claimed"]
            assert provider.calls == 1
            assert handoff.response == EmbeddingResult(
                vectors=((0.1,),),
                input_tokens=7,
            )
            assert handoff.usage_record.metric == "embedding_calls"
            assert handoff.usage_record.input_tokens == 7
            assert handoff.usage_record.output_tokens == 0
            assert handoff.usage_record.model_id == model_id
            assert handoff.usage_record.price_version == 2
            assert handoff.usage_record.dancoin_cost == Decimal("0.01")
            assert handoff.settlement is not None
            assert handoff.settlement.type == "settle"
            assert handoff.settlement.amount == Decimal("-0.01")
            assert (
                await read_one(
                    select(LlmModel.version).where(
                        LlmModel.model_id == model_id,
                        LlmModel.is_active.is_(True),
                    )
                )
                == 2
            )
            assert await read_one(
                select(UsageCounter.value).where(
                    UsageCounter.project_id == project_id,
                    UsageCounter.period_start == period_start,
                    UsageCounter.metric == "embedding_calls",
                )
            ) == Decimal("1.000000")
            settled_reservation = await read_one(
                select(DancoinReservation).where(DancoinReservation.operation_id == operation_id)
            )
            assert settled_reservation.status == "settled"

            denied_operation_id = f"{operation_id}-denied"
            with pytest.raises(EntitlementAccessError) as access_error:
                await run_billed_embedding_call(
                    session_factory,
                    provider=provider,
                    account_id=denied_account_id,
                    project_id=denied_project_id,
                    operation_id=denied_operation_id,
                    model_id=model_id,
                    price_version=None,
                    texts=["hello"],
                    period_start=period_start,
                    period_end=period_end,
                )

            assert access_error.value.code == "feature_unavailable"
            assert provider.calls == 1
            assert (
                await read_one(
                    select(DancoinReservation.id).where(
                        DancoinReservation.operation_id == denied_operation_id
                    )
                )
                is None
            )

            ambiguous_operation_id = f"{operation_id}-ambiguous"

            class AmbiguousEmbeddingProvider:
                model_id = "test-provider/embedding"

                def __init__(self) -> None:
                    self.calls = 0

                async def embed(self, *, texts: list[str]) -> EmbeddingResult:
                    self.calls += 1
                    assert texts == ["hello"]
                    reservation = await read_one(
                        select(DancoinReservation).where(
                            DancoinReservation.operation_id == ambiguous_operation_id
                        )
                    )
                    assert reservation is not None
                    assert reservation.status == "reserved"
                    assert reservation.provider_claimed_at is not None
                    raise LLMProviderAmbiguousError("embedding outcome is unknown")

            ambiguous_provider = AmbiguousEmbeddingProvider()
            with pytest.raises(LLMProviderAmbiguousError):
                await run_billed_embedding_call(
                    session_factory,
                    provider=ambiguous_provider,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=ambiguous_operation_id,
                    model_id=model_id,
                    price_version=None,
                    texts=["hello"],
                    period_start=period_start,
                    period_end=period_end,
                )
            assert ambiguous_provider.calls == 1
            assert (
                await read_one(
                    select(UsageRecord.id).where(
                        UsageRecord.idempotency_key == ambiguous_operation_id
                    )
                )
                is None
            )

            with pytest.raises(ReservationAlreadyClaimedError):
                await run_billed_embedding_call(
                    session_factory,
                    provider=ambiguous_provider,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=ambiguous_operation_id,
                    model_id=model_id,
                    price_version=None,
                    texts=["hello"],
                    period_start=period_start,
                    period_end=period_end,
                )
            assert ambiguous_provider.calls == 1

            reconciled_at = datetime.now(UTC) + timedelta(days=2)
            assert (
                await in_transaction(
                    lambda db: reconcile_expired_reservations(
                        db,
                        now=reconciled_at,
                    )
                )
                == 1
            )
            ambiguous_reservation = await read_one(
                select(DancoinReservation).where(
                    DancoinReservation.operation_id == ambiguous_operation_id
                )
            )
            assert ambiguous_reservation is not None
            assert ambiguous_reservation.status == "timeout_charged"
            assert ambiguous_reservation.provider_claimed_at is not None

            operation_digest = hashlib.sha256(ambiguous_operation_id.encode("utf-8")).hexdigest()
            timeout_reference = f"dancoin:timeout:{operation_digest}"
            timeout_charge = await read_one(
                select(DancoinTransaction).where(DancoinTransaction.reference == timeout_reference)
            )
            assert timeout_charge is not None
            assert timeout_charge.type == "timeout_charge"
            assert timeout_charge.amount == -ambiguous_reservation.amount

            with pytest.raises(InvalidReservationStateError):
                await run_billed_embedding_call(
                    session_factory,
                    provider=ambiguous_provider,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=ambiguous_operation_id,
                    model_id=model_id,
                    price_version=None,
                    texts=["hello"],
                    period_start=period_start,
                    period_end=period_end,
                )
            assert ambiguous_provider.calls == 1
            assert (
                await in_transaction(
                    lambda db: reconcile_expired_reservations(
                        db,
                        now=reconciled_at,
                    )
                )
                == 0
            )

            late_usage, late_adjustment = await in_transaction(
                lambda db: record_llm_usage_and_settle(
                    db,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=ambiguous_operation_id,
                    input_tokens=7,
                    output_tokens=0,
                    model_id=model_id,
                    price_version=2,
                    period_start=period_start,
                    period_end=period_end,
                    metric="embedding_calls",
                )
            )
            assert late_usage.metric == "embedding_calls"
            assert late_usage.input_tokens == 7
            assert late_usage.output_tokens == 0
            assert late_usage.price_version == 2
            assert late_usage.dancoin_cost == Decimal("0.01")
            assert late_adjustment is not None
            assert late_adjustment.type == "adjustment"
            assert late_adjustment.amount == (
                ambiguous_reservation.amount - late_usage.dancoin_cost
            )
            adjustment_reference = f"dancoin:timeout-correction:{operation_digest}"

            with pytest.raises(LLMOperationAlreadyCompletedError):
                await run_billed_embedding_call(
                    session_factory,
                    provider=ambiguous_provider,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=ambiguous_operation_id,
                    model_id=model_id,
                    price_version=None,
                    texts=["hello"],
                    period_start=period_start,
                    period_end=period_end,
                )
            assert ambiguous_provider.calls == 1

            replayed_usage, replayed_adjustment = await in_transaction(
                lambda db: record_llm_usage_and_settle(
                    db,
                    account_id=account_id,
                    project_id=project_id,
                    operation_id=ambiguous_operation_id,
                    input_tokens=7,
                    output_tokens=0,
                    model_id=model_id,
                    price_version=2,
                    period_start=period_start,
                    period_end=period_end,
                    metric="embedding_calls",
                )
            )
            assert replayed_usage.id == late_usage.id
            assert replayed_adjustment is not None
            assert replayed_adjustment.id == late_adjustment.id
            assert (
                await read_one(
                    select(func.count())
                    .select_from(DancoinTransaction)
                    .where(DancoinTransaction.reference == timeout_reference)
                )
                == 1
            )
            assert (
                await read_one(
                    select(func.count())
                    .select_from(DancoinTransaction)
                    .where(DancoinTransaction.reference == adjustment_reference)
                )
                == 1
            )
            assert await read_one(
                select(UsageCounter.value).where(
                    UsageCounter.project_id == project_id,
                    UsageCounter.period_start == period_start,
                    UsageCounter.metric == "embedding_calls",
                )
            ) == Decimal("2.000000")
        finally:
            try:
                if engine is not None:
                    await engine.dispose()
            finally:
                try:
                    if schema_created:
                        cleanup_engine = create_async_engine(
                            database_url,
                            pool_size=1,
                            max_overflow=0,
                        )
                        try:
                            async with cleanup_engine.begin() as connection:
                                await connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
                        finally:
                            await cleanup_engine.dispose()
                finally:
                    await bootstrap_engine.dispose()

    asyncio.run(verify())
