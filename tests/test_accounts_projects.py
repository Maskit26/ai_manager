import asyncio
import io
import os
from copy import deepcopy
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from pydantic import ValidationError
from sqlalchemy import delete, insert, select, text, update
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from ai_seller_core.core.config import Settings
from ai_seller_core.dialog.runtime import DialogVariableUpdate
from ai_seller_core.dialog.session_service import close_session, open_or_resume_session
from ai_seller_core.persistence.access_policy import (
    AccountRole,
    AuthorizationError,
    PlatformPrincipal,
    Principal,
)
from ai_seller_core.persistence.agent_release_projection_service import (
    prepare_release_runtime_projection,
)
from ai_seller_core.persistence.idempotency_service import (
    IdempotencyConflictError,
    execute_idempotently,
)
from ai_seller_core.persistence.identity_service import (
    IdentityConflictError,
    link_account_identity,
    link_user_identity,
    provision_account,
    provision_user,
    reconcile_account_identity,
    reconcile_user_identity,
    resolve_account_id,
    resolve_user_id,
)
from ai_seller_core.persistence.models import (
    Account,
    AccountEntitlement,
    AccountIdentity,
    AccountMembership,
    Agent,
    AgentDraft,
    AgentRelease,
    AgentSlot,
    AgentTestMessage,
    AgentTestSession,
    AuditLog,
    BackgroundJob,
    Channel,
    ChatMessage,
    DancoinBalance,
    DancoinPackage,
    DancoinReservation,
    DancoinTransaction,
    DialogSession,
    InboxEvent,
    Invoice,
    LlmModel,
    OutboxMessage,
    Payment,
    PaymentEvent,
    Project,
    ScenarioTemplateVersion,
    Subscription,
    TariffPlan,
    UsageRecord,
    User,
    UserIdentity,
)
from ai_seller_core.persistence.retention import purge_expired_test_sessions
from ai_seller_core.persistence.scenario_template_service import (
    create_platform_template,
    create_platform_template_version,
    create_project_template,
    create_project_template_version,
    get_platform_template,
    get_project_template,
    install_scenario_template,
    list_platform_templates,
    publish_platform_template_version,
    publish_project_template_version,
)
from ai_seller_core.persistence.session_lease import acquire_session_lease, assert_current_fence

ROOT = Path(__file__).resolve().parents[1]


def alembic_config(output: io.StringIO | None = None) -> Config:
    config = Config(str(ROOT / "alembic.ini"), output_buffer=output)
    config.set_main_option("script_location", str(ROOT / "migrations"))
    return config


def test_accounts_projects_offline_migration() -> None:
    output = io.StringIO()
    command.upgrade(alembic_config(output), "head", sql=True)
    sql = output.getvalue()

    assert "CREATE TABLE accounts" in sql
    assert "CREATE TABLE account_memberships" in sql
    assert "CREATE TABLE account_identities" in sql
    assert "CREATE TABLE users" in sql
    assert "CREATE TABLE user_identities" in sql
    assert "CREATE TABLE entitlements" in sql
    assert "CREATE TABLE projects" in sql
    assert "CREATE TABLE channels" in sql
    for table in (
        "scenario_templates",
        "scenario_template_versions",
        "scenario_template_installations",
    ):
        assert f"CREATE TABLE {table}" in sql
    for table in (
        "tariff_plans",
        "llm_models",
        "dancoin_packages",
        "subscriptions",
        "dancoin_balances",
        "dancoin_transactions",
        "dancoin_reservations",
        "invoices",
        "payments",
        "payment_events",
        "usage_records",
        "agent_slots",
    ):
        assert f"CREATE TABLE {table}" in sql
    assert "FOREIGN KEY(account_id) REFERENCES accounts (id) ON DELETE RESTRICT" in sql
    assert "fk_account_memberships_user_id_users" in sql
    assert "fk_audit_log_actor_id_users" in sql
    assert "uq_user_identities_provider_external_id" in sql
    assert "uq_account_identities_provider_external_id" in sql
    assert "fk_account_identities_account_id_accounts" in sql
    assert "DROP COLUMN external_id" in sql
    assert "uq_account_memberships_account_user" in sql
    assert "uq_entitlements_account_id" in sql
    assert "uq_tariff_plans_code_version" in sql
    assert "uq_llm_models_model_version" in sql
    assert "uq_dancoin_packages_code_version" in sql
    assert "uq_usage_records_idempotency_key" in sql
    assert "trg_dancoin_transactions_immutable" in sql
    assert "trg_usage_records_immutable" in sql
    assert "trg_scenario_template_versions_immutable" in sql
    assert "uq_scenario_template_versions_template_version" in sql
    assert "fk_scenario_template_installations_draft" in sql
    assert "fk_scenario_template_installations_version" in sql
    assert "trg_subscriptions_invalidate_entitlements" in sql
    assert "trg_dancoin_balances_invalidate_entitlements" in sql
    assert "trg_agent_slots_invalidate_entitlements" in sql
    assert "ck_entitlements_max_projects_nonnegative" in sql
    assert "ix_projects_account_id" in sql
    assert "fk_dialog_sessions_project_channel" in sql
    assert "fk_inbox_project_channel" in sql
    assert "fk_outbox_project_channel" in sql
    assert "DO $$ BEGIN IF EXISTS (SELECT 1 FROM dialog_sessions" in sql
    assert "RAISE EXCEPTION 'Cannot backfill account_id for existing escalations.'" in sql
    assert (
        "RAISE EXCEPTION 'A legacy escalation assignee cannot be mapped to an account membership.'"
    ) in sql
    assert "RAISE EXCEPTION 'Cannot migrate duplicate open escalations for a dialog.'" in sql
    assert "RAISE EXCEPTION 'Cannot migrate an operator assigned to multiple open dialogs.'" in sql
    assert (
        "RAISE EXCEPTION 'Cannot migrate an open escalation without an active project operator.'"
        in sql
    )
    for table in ("background_jobs", "inbox", "outbox", "chat_messages"):
        assert f"DO $$ BEGIN IF EXISTS (SELECT 1 FROM {table} WHERE project_id IS NULL)" in sql


def test_accounts_projects_postgresql_migrations() -> None:
    test_database_url = os.environ.pop("DATABASE_URL", None)
    try:
        database_url = Settings().database_url.get_secret_value()
    except ValidationError as error:
        if any(
            item["loc"] == ("database_url",) and item["type"] == "missing"
            for item in error.errors()
        ):
            pytest.skip("Configure DATABASE_URL for PostgreSQL tests")
        raise
    finally:
        if test_database_url is not None:
            os.environ["DATABASE_URL"] = test_database_url

    async def verify() -> None:
        engine = create_async_engine(database_url)
        schema = f"test_accounts_{uuid4().hex}"
        schema_created = False
        try:
            async with engine.begin() as connection:
                await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
            schema_created = True
            async with engine.begin() as connection:
                await connection.execute(text(f'SET LOCAL search_path TO "{schema}"'))

                def upgrade(sync_connection) -> None:
                    config = alembic_config()
                    config.attributes["connection"] = sync_connection
                    command.upgrade(config, "20261129_idempotency_not_null")
                    sync_connection.execute(
                        text(
                            "INSERT INTO accounts (id, external_id, status) "
                            "VALUES ('legacy-account', "
                            "'11111111-1111-4111-8111-111111111111', 'active')"
                        )
                    )
                    sync_connection.execute(
                        text(
                            "INSERT INTO account_memberships "
                            "(id, account_id, user_id, role) "
                            "VALUES ('legacy-member', 'legacy-account', 'user-1', 'owner')"
                        )
                    )
                    sync_connection.execute(
                        text(
                            "INSERT INTO projects "
                            "(id, account_id, locale, timezone, settings, status) "
                            "VALUES ('legacy-project', 'legacy-account', 'en', 'UTC', "
                            "'{}', 'active')"
                        )
                    )
                    sync_connection.execute(
                        text(
                            "INSERT INTO audit_log "
                            "(id, account_id, project_id, actor_id, action, entity_type, "
                            "entity_id, diff) VALUES ('legacy-audit', 'legacy-account', "
                            "'legacy-project', 'legacy-actor', 'migration.test', 'project', "
                            "'legacy-project', '{}'::jsonb)"
                        )
                    )
                    command.upgrade(config, "head")
                    command.upgrade(config, "head")

                await connection.run_sync(upgrade)
                assert await connection.scalar(text("SELECT count(*) FROM alembic_version")) == 1
                assert await connection.scalar(text("SELECT version_num FROM alembic_version")) == (
                    "20261228_llm_model_meta"
                )
                assert (
                    await connection.scalar(select(User.id).where(User.id == "user-1")) == "user-1"
                )
                assert (
                    await connection.scalar(
                        select(AccountIdentity.external_account_id).where(
                            AccountIdentity.account_id == "legacy-account",
                            AccountIdentity.identity_provider == "bitrix",
                        )
                    )
                    == "11111111-1111-4111-8111-111111111111"
                )
                assert (
                    await connection.scalar(
                        select(AuditLog.actor_id).where(AuditLog.id == "legacy-audit")
                    )
                    == "legacy-actor"
                )
                assert (
                    await connection.scalar(
                        select(AccountMembership.id).where(AccountMembership.id == "legacy-member")
                    )
                    == "legacy-member"
                )
                await connection.execute(delete(AuditLog).where(AuditLog.id == "legacy-audit"))
                await connection.execute(delete(Project).where(Project.id == "legacy-project"))
                await connection.execute(
                    delete(AccountIdentity).where(AccountIdentity.account_id == "legacy-account")
                )
                await connection.execute(
                    delete(AccountMembership).where(AccountMembership.id == "legacy-member")
                )
                await connection.execute(delete(Account).where(Account.id == "legacy-account"))
                idempotency_nullability = await connection.execute(
                    text(
                        "SELECT table_name, is_nullable "
                        "FROM information_schema.columns "
                        "WHERE table_schema = current_schema() "
                        "AND table_name IN ('invoices', 'payments') "
                        "AND column_name = 'idempotency_key'"
                    )
                )
                assert dict(idempotency_nullability.all()) == {
                    "invoices": "NO",
                    "payments": "NO",
                }

                project = {
                    "id": "project-1",
                    "account_id": "missing",
                    "locale": "ru",
                    "timezone": "UTC",
                    "settings": {},
                    "status": "active",
                }
                with pytest.raises(IntegrityError):
                    async with connection.begin_nested():
                        await connection.execute(insert(Project), project)

                await connection.execute(
                    insert(Account),
                    {"id": "account-1", "status": "active"},
                )
                await connection.execute(insert(Project), {**project, "account_id": "account-1"})
                await connection.execute(
                    text(
                        "INSERT INTO scenario_templates (id, scope, project_id, name) "
                        "VALUES ('template-1', 'platform', NULL, 'Shared template')"
                    )
                )
                await connection.execute(
                    text(
                        "INSERT INTO scenario_template_versions "
                        "(id, template_id, version, scenario_graph, kind, status) "
                        "VALUES ('template-version-1', 'template-1', 1, '{}'::jsonb, "
                        "'single', 'draft')"
                    )
                )
                with pytest.raises(IntegrityError):
                    async with connection.begin_nested():
                        await connection.execute(
                            text(
                                "INSERT INTO scenario_template_versions "
                                "(id, template_id, version, scenario_graph, kind, status) "
                                "VALUES ('template-version-duplicate', 'template-1', 1, "
                                "'{}'::jsonb, 'single', 'draft')"
                            )
                        )
                await connection.execute(
                    text(
                        "UPDATE scenario_template_versions "
                        "SET status = 'published', published_at = now() "
                        "WHERE id = 'template-version-1'"
                    )
                )
                with pytest.raises(DBAPIError):
                    async with connection.begin_nested():
                        await connection.execute(
                            text(
                                "UPDATE scenario_template_versions "
                                "SET scenario_graph = '{\"changed\": true}'::jsonb "
                                "WHERE id = 'template-version-1'"
                            )
                        )
                await connection.execute(
                    text(
                        "INSERT INTO scenario_template_versions "
                        "(id, template_id, version, scenario_graph, kind, status) "
                        "VALUES ('template-version-2', 'template-1', 2, '{}'::jsonb, "
                        "'single', 'published')"
                    )
                )
                with pytest.raises(DBAPIError):
                    async with connection.begin_nested():
                        await connection.execute(
                            text(
                                "DELETE FROM scenario_template_versions "
                                "WHERE id = 'template-version-2'"
                            )
                        )
                await connection.execute(
                    insert(Account),
                    {"id": "account-2", "status": "active"},
                )
                await connection.execute(insert(User), {"id": "user-2"})
                await connection.execute(
                    insert(AccountIdentity),
                    [
                        {
                            "id": "account-identity-1",
                            "account_id": "account-1",
                            "identity_provider": "bitrix",
                            "external_account_id": "22222222-2222-4222-8222-222222222222",
                        },
                        {
                            "id": "account-identity-2",
                            "account_id": "account-2",
                            "identity_provider": "bitrix",
                            "external_account_id": "33333333-3333-4333-8333-333333333333",
                        },
                    ],
                )
                await connection.execute(
                    insert(Project),
                    {**project, "id": "project-2", "account_id": "account-2"},
                )
                async with AsyncSession(bind=connection, expire_on_commit=False) as session:
                    async with session.begin():
                        provisioned_account = await provision_account(
                            session,
                            identity_provider="bitrix",
                            external_account_id="44444444-4444-4444-8444-444444444444",
                        )
                        repeated_account = await provision_account(
                            session,
                            identity_provider="bitrix",
                            external_account_id="44444444-4444-4444-8444-444444444444",
                            status="disabled",
                        )
                        assert repeated_account.id == provisioned_account.id
                        assert repeated_account.status == "active"
                        await link_account_identity(
                            session,
                            account_id=provisioned_account.id,
                            identity_provider="new-site",
                            external_account_id="55555555-5555-4555-8555-555555555555",
                        )
                        assert (
                            await resolve_account_id(
                                session,
                                identity_provider="new-site",
                                external_account_id="55555555-5555-4555-8555-555555555555",
                            )
                            == provisioned_account.id
                        )
                        recovered_account_identity = await reconcile_account_identity(
                            session,
                            account_id=provisioned_account.id,
                            identity_provider="recovery-site",
                            external_account_id="88888888-8888-4888-8888-888888888888",
                        )
                        repeated_recovered_account_identity = await reconcile_account_identity(
                            session,
                            account_id=provisioned_account.id,
                            identity_provider="recovery-site",
                            external_account_id="88888888-8888-4888-8888-888888888888",
                        )
                        assert (
                            repeated_recovered_account_identity.id == recovered_account_identity.id
                        )
                        assert (
                            await resolve_account_id(
                                session,
                                identity_provider="recovery-site",
                                external_account_id="88888888-8888-4888-8888-888888888888",
                            )
                            == provisioned_account.id
                        )
                        with pytest.raises(IdentityConflictError):
                            await reconcile_account_identity(
                                session,
                                account_id="account-2",
                                identity_provider="recovery-site",
                                external_account_id="88888888-8888-4888-8888-888888888888",
                            )
                        with pytest.raises(IdentityConflictError):
                            await link_account_identity(
                                session,
                                account_id="account-2",
                                identity_provider="bitrix",
                                external_account_id="44444444-4444-4444-8444-444444444444",
                            )

                        provisioned_user = await provision_user(
                            session,
                            identity_provider="bitrix",
                            external_user_id="66666666-6666-4666-8666-666666666666",
                        )
                        repeated_user = await provision_user(
                            session,
                            identity_provider="bitrix",
                            external_user_id="66666666-6666-4666-8666-666666666666",
                        )
                        assert repeated_user.id == provisioned_user.id
                        await link_user_identity(
                            session,
                            user_id=provisioned_user.id,
                            identity_provider="new-site",
                            external_user_id="77777777-7777-4777-8777-777777777777",
                        )
                        assert (
                            await resolve_user_id(
                                session,
                                identity_provider="new-site",
                                external_user_id="77777777-7777-4777-8777-777777777777",
                            )
                            == provisioned_user.id
                        )
                        recovered_user_identity = await reconcile_user_identity(
                            session,
                            user_id=provisioned_user.id,
                            identity_provider="recovery-site",
                            external_user_id="99999999-9999-4999-8999-999999999999",
                        )
                        repeated_recovered_user_identity = await reconcile_user_identity(
                            session,
                            user_id=provisioned_user.id,
                            identity_provider="recovery-site",
                            external_user_id="99999999-9999-4999-8999-999999999999",
                        )
                        assert repeated_recovered_user_identity.id == recovered_user_identity.id
                        assert (
                            await resolve_user_id(
                                session,
                                identity_provider="recovery-site",
                                external_user_id="99999999-9999-4999-8999-999999999999",
                            )
                            == provisioned_user.id
                        )
                        with pytest.raises(IdentityConflictError):
                            await reconcile_user_identity(
                                session,
                                user_id="user-2",
                                identity_provider="recovery-site",
                                external_user_id="99999999-9999-4999-8999-999999999999",
                            )
                        with pytest.raises(IdentityConflictError):
                            await link_user_identity(
                                session,
                                user_id="user-2",
                                identity_provider="bitrix",
                                external_user_id="66666666-6666-4666-8666-666666666666",
                            )
                await connection.execute(
                    insert(Channel),
                    [
                        {"project_id": "project-1", "channel_id": "channel-1"},
                        {"project_id": "project-1", "channel_id": "project-1-only-channel"},
                        {"project_id": "project-2", "channel_id": "channel-1"},
                    ],
                )
                await connection.execute(
                    insert(AccountMembership),
                    {
                        "id": "member-1",
                        "account_id": "account-1",
                        "user_id": "user-1",
                        "role": "owner",
                    },
                )
                await connection.execute(
                    insert(UserIdentity),
                    [
                        {
                            "id": "identity-1",
                            "user_id": "user-1",
                            "identity_provider": "bitrix",
                            "external_user_id": "bitrix-user-1",
                        },
                        {
                            "id": "identity-2",
                            "user_id": "user-1",
                            "identity_provider": "new-site",
                            "external_user_id": "new-site-user-1",
                        },
                    ],
                )
                await connection.execute(
                    insert(AuditLog),
                    {
                        "id": "audit-user-1",
                        "account_id": "account-1",
                        "project_id": "project-1",
                        "actor_id": "user-1",
                        "action": "test.user_actor",
                        "entity_type": "project",
                        "entity_id": "project-1",
                    },
                )
                await connection.execute(
                    insert(AuditLog),
                    {
                        "id": "audit-system-1",
                        "account_id": "account-1",
                        "project_id": "project-1",
                        "system_actor": "test-worker",
                        "action": "test.system_actor",
                        "entity_type": "project",
                        "entity_id": "project-1",
                    },
                )
                await connection.execute(
                    insert(AccountEntitlement),
                    {"id": "entitlement-1", "account_id": "account-1"},
                )
                await connection.execute(
                    insert(AccountEntitlement),
                    {
                        "id": "entitlement-2",
                        "account_id": "account-2",
                        "max_catalog_sources_per_project": None,
                    },
                )
                period_start = datetime(2026, 1, 1, tzinfo=UTC)
                period_end = datetime(2026, 2, 1, tzinfo=UTC)
                await connection.execute(
                    insert(TariffPlan),
                    {
                        "id": "plan-version-1",
                        "code": "test-plan",
                        "version": 1,
                        "name": "Test plan",
                    },
                )
                await connection.execute(
                    insert(TariffPlan),
                    {
                        "id": "plan-version-2",
                        "code": "test-plan",
                        "version": 2,
                        "name": "Test plan v2",
                    },
                )
                with pytest.raises(IntegrityError):
                    async with connection.begin_nested():
                        await connection.execute(
                            insert(TariffPlan),
                            {
                                "id": "duplicate-plan-version",
                                "code": "test-plan",
                                "version": 1,
                                "name": "Duplicate plan",
                            },
                        )

                await connection.execute(
                    insert(LlmModel),
                    {
                        "id": "model-version-1",
                        "model_id": "test-provider/model",
                        "version": 1,
                        "name": "Test model",
                        "input_price_per_1k": Decimal("0.00100000"),
                        "output_price_per_1k": Decimal("0.00200000"),
                        "is_active": True,
                    },
                )
                await connection.execute(
                    insert(DancoinPackage),
                    {
                        "id": "package-version-1",
                        "code": "test-package",
                        "version": 1,
                        "name": "Test package",
                        "dancoin_amount": Decimal("10.00"),
                        "price_amount": Decimal("5.00"),
                        "currency": "USD",
                    },
                )

                await connection.execute(
                    insert(Subscription),
                    {
                        "id": "subscription-1",
                        "account_id": "account-1",
                        "tariff_plan_id": "plan-version-1",
                        "status": "active",
                        "current_period_start": period_start,
                        "current_period_end": period_end,
                        "snapshot": {"schema_version": 1, "plan": "test-plan"},
                    },
                )
                with pytest.raises(IntegrityError):
                    async with connection.begin_nested():
                        await connection.execute(
                            insert(Subscription),
                            {
                                "id": "subscription-duplicate-current",
                                "account_id": "account-1",
                                "tariff_plan_id": "plan-version-2",
                                "status": "trial",
                                "current_period_start": period_start,
                                "current_period_end": period_end,
                                "snapshot": {"schema_version": 1},
                            },
                        )
                await connection.execute(
                    insert(Subscription),
                    {
                        "id": "subscription-trial-history",
                        "account_id": "account-2",
                        "tariff_plan_id": "plan-version-1",
                        "status": "canceled",
                        "trial_used": True,
                        "current_period_start": period_start,
                        "current_period_end": period_end,
                        "snapshot": {"schema_version": 1},
                    },
                )
                with pytest.raises(IntegrityError):
                    async with connection.begin_nested():
                        await connection.execute(
                            insert(Subscription),
                            {
                                "id": "subscription-second-trial",
                                "account_id": "account-2",
                                "tariff_plan_id": "plan-version-2",
                                "status": "canceled",
                                "trial_used": True,
                                "current_period_start": period_start,
                                "current_period_end": period_end,
                                "snapshot": {"schema_version": 1},
                            },
                        )
                with pytest.raises(DBAPIError):
                    async with connection.begin_nested():
                        await connection.execute(
                            update(Subscription)
                            .where(Subscription.id == "subscription-1")
                            .values(snapshot={"schema_version": 2})
                        )

                await connection.execute(insert(DancoinBalance), {"account_id": "account-1"})
                await connection.execute(
                    insert(DancoinTransaction),
                    {
                        "id": "ledger-grant-1",
                        "account_id": "account-1",
                        "reference": "grant:account-1:period-1",
                        "type": "grant",
                        "source": "grant",
                        "amount": Decimal("10.00"),
                        "balance_after": Decimal("10.00"),
                    },
                )
                with pytest.raises(DBAPIError):
                    async with connection.begin_nested():
                        await connection.execute(
                            update(DancoinTransaction)
                            .where(DancoinTransaction.id == "ledger-grant-1")
                            .values(amount=Decimal("9.00"))
                        )
                await connection.execute(
                    insert(DancoinReservation),
                    {
                        "id": "reservation-1",
                        "account_id": "account-1",
                        "operation_id": "llm-call-1",
                        "amount": Decimal("2.00"),
                        "grant_amount": Decimal("2.00"),
                        "purchased_amount": Decimal("0.00"),
                        "status": "reserved",
                    },
                )

                await connection.execute(
                    insert(Invoice),
                    {
                        "id": "invoice-1",
                        "account_id": "account-1",
                        "number": "INV-1",
                        "purchase_type": "tariff",
                        "status": "pending",
                        "idempotency_key": "invoice-create-1",
                        "snapshot": {
                            "schema_version": 1,
                            "item": {"code": "test-plan", "version": 1},
                        },
                        "currency": "USD",
                        "total": Decimal("5.00"),
                    },
                )
                with pytest.raises(DBAPIError):
                    async with connection.begin_nested():
                        await connection.execute(
                            update(Invoice)
                            .where(Invoice.id == "invoice-1")
                            .values(snapshot={"schema_version": 2})
                        )
                await connection.execute(
                    insert(Payment),
                    {
                        "id": "payment-1",
                        "account_id": "account-1",
                        "invoice_id": "invoice-1",
                        "provider": "test",
                        "external_payment_id": "external-payment-1",
                        "idempotency_key": "checkout-1",
                        "amount": Decimal("5.00"),
                        "currency": "USD",
                        "status": "pending",
                    },
                )
                await connection.execute(
                    insert(Payment),
                    {
                        "id": "payment-succeeded-1",
                        "account_id": "account-1",
                        "invoice_id": "invoice-1",
                        "provider": "test",
                        "external_payment_id": "external-payment-succeeded-1",
                        "idempotency_key": "checkout-succeeded-1",
                        "amount": Decimal("5.00"),
                        "currency": "USD",
                        "status": "succeeded",
                    },
                )
                with pytest.raises(IntegrityError):
                    async with connection.begin_nested():
                        await connection.execute(
                            insert(Payment),
                            {
                                "id": "payment-succeeded-2",
                                "account_id": "account-1",
                                "invoice_id": "invoice-1",
                                "provider": "test",
                                "external_payment_id": "external-payment-succeeded-2",
                                "idempotency_key": "checkout-succeeded-2",
                                "amount": Decimal("5.00"),
                                "currency": "USD",
                                "status": "succeeded",
                            },
                        )
                with pytest.raises(IntegrityError):
                    async with connection.begin_nested():
                        await connection.execute(
                            insert(Payment),
                            {
                                "id": "payment-cross-account",
                                "account_id": "account-2",
                                "invoice_id": "invoice-1",
                                "provider": "test",
                                "amount": Decimal("5.00"),
                                "currency": "USD",
                                "status": "pending",
                            },
                        )
                await connection.execute(
                    insert(PaymentEvent),
                    {
                        "id": "payment-event-1",
                        "account_id": "account-1",
                        "payment_id": "payment-1",
                        "invoice_id": "invoice-1",
                        "provider": "test",
                        "provider_event_id": "provider-event-1",
                        "event_type": "payment.succeeded",
                    },
                )
                with pytest.raises(IntegrityError):
                    async with connection.begin_nested():
                        await connection.execute(
                            insert(PaymentEvent),
                            {
                                "id": "payment-event-duplicate",
                                "account_id": "account-1",
                                "payment_id": "payment-1",
                                "invoice_id": "invoice-1",
                                "provider": "test",
                                "provider_event_id": "provider-event-1",
                                "event_type": "payment.succeeded",
                            },
                        )

                await connection.execute(
                    insert(UsageRecord),
                    {
                        "id": "usage-1",
                        "account_id": "account-1",
                        "project_id": "project-1",
                        "metric": "llm_call",
                        "quantity": Decimal("1.000000"),
                        "unit": "call",
                        "input_tokens": 100,
                        "output_tokens": 20,
                        "model_id": "test-provider/model",
                        "price_version": 1,
                        "dancoin_cost": Decimal("0.01"),
                        "period_start": period_start,
                        "period_end": period_end,
                        "idempotency_key": "usage-operation-1",
                    },
                )
                with pytest.raises(IntegrityError):
                    async with connection.begin_nested():
                        await connection.execute(
                            insert(UsageRecord),
                            {
                                "id": "usage-cross-project",
                                "account_id": "account-1",
                                "project_id": "project-2",
                                "metric": "llm_call",
                                "quantity": Decimal("1.000000"),
                                "unit": "call",
                                "dancoin_cost": Decimal("0.01"),
                                "period_start": period_start,
                                "idempotency_key": "usage-operation-2",
                            },
                        )
                with pytest.raises(IntegrityError):
                    async with connection.begin_nested():
                        await connection.execute(
                            insert(UsageRecord),
                            {
                                "id": "usage-duplicate-idempotency",
                                "account_id": "account-1",
                                "project_id": "project-1",
                                "metric": "llm_call",
                                "quantity": Decimal("1.000000"),
                                "unit": "call",
                                "dancoin_cost": Decimal("0.01"),
                                "period_start": period_start,
                                "idempotency_key": "usage-operation-1",
                            },
                        )
                await connection.execute(
                    insert(AgentSlot),
                    {
                        "project_id": "project-1",
                        "slot_limit": 3,
                        "used_slots": 1,
                    },
                )

                entitlement = await connection.execute(
                    select(
                        AccountEntitlement.catalog_import_enabled,
                        AccountEntitlement.knowledge_base_enabled,
                        AccountEntitlement.multi_channel_enabled,
                        AccountEntitlement.max_projects,
                        AccountEntitlement.max_catalog_sources_per_project,
                    ).where(AccountEntitlement.account_id == "account-1")
                )
                entitlement = entitlement.one()
                assert entitlement.catalog_import_enabled is True
                assert entitlement.knowledge_base_enabled is True
                assert entitlement.multi_channel_enabled is True
                assert entitlement.max_projects is None
                assert entitlement.max_catalog_sources_per_project == 1
                unlimited_catalog_sources = await connection.scalar(
                    select(AccountEntitlement.max_catalog_sources_per_project).where(
                        AccountEntitlement.account_id == "account-2"
                    )
                )
                assert unlimited_catalog_sources is None
                await connection.execute(
                    text(
                        "INSERT INTO agents (id, project_id, status) VALUES "
                        "('agent-1', 'project-1', 'draft'), "
                        "('agent-2', 'project-2', 'draft')"
                    )
                )
                await connection.execute(
                    text(
                        "INSERT INTO agent_drafts (project_id, agent_id, config, layout) "
                        "VALUES ('project-1', 'agent-1', '{}'::jsonb, '{}'::jsonb)"
                    )
                )
                await connection.execute(
                    text(
                        "INSERT INTO agent_drafts (project_id, agent_id, config, layout) "
                        "VALUES ('project-2', 'agent-2', '{}'::jsonb, '{}'::jsonb)"
                    )
                )
                await connection.execute(
                    text(
                        "INSERT INTO scenario_template_installations "
                        "(installation_id, project_id, agent_id, source_template_id, "
                        "source_version, copied_scenario_ids) "
                        "VALUES ('template-install-1', 'project-1', 'agent-1', "
                        "'template-1', 1, '[\"scenario-copy-1\"]'::jsonb)"
                    )
                )
                assert (
                    await connection.scalar(
                        text(
                            "SELECT source_version FROM scenario_template_installations "
                            "WHERE installation_id = 'template-install-1'"
                        )
                    )
                    == 1
                )
                await connection.execute(
                    text(
                        """INSERT INTO agent_releases
                        (id, project_id, agent_id, version, snapshot) VALUES
                        ('release-1', 'project-1', 'agent-1', 1,
                         '{"prompt": {}, "tone": {}, "model_settings": {},
                           "sales_rules": {}, "functions": {},
                           "response_settings": {"unmatched_action": "handoff_to_operator"},
                           "scenario_graph": {"schema_version": 1, "groups": [],
                                              "scenarios": []}}'::jsonb),
                        ('release-2', 'project-2', 'agent-2', 1,
                         '{"prompt": {}, "tone": {}, "model_settings": {},
                           "sales_rules": {}, "functions": {},
                           "response_settings": {}}'::jsonb)"""
                    )
                )
                await connection.execute(
                    text(
                        "UPDATE agents SET status = 'active', active_release_id = "
                        "CASE id WHEN 'agent-1' THEN 'release-1' ELSE 'release-2' END"
                    )
                )

                project_graph = {
                    "schema_version": 1,
                    "groups": [{"id": "default", "name": "Default"}],
                    "scenarios": [
                        {
                            "id": "greeting",
                            "group_id": "default",
                            "enabled": True,
                            "priority": 1,
                            "entry_node_id": "trigger",
                            "nodes": [
                                {
                                    "id": "trigger",
                                    "type": "trigger",
                                    "event": "message.received",
                                },
                                {
                                    "id": "reply",
                                    "type": "action",
                                    "action": "send_message",
                                    "text_variants": ["Hello!"],
                                },
                                {"id": "end", "type": "end"},
                            ],
                            "edges": [
                                {"source": "trigger", "target": "reply"},
                                {"source": "reply", "target": "end"},
                            ],
                        }
                    ],
                }
                owner_1 = Principal(
                    user_id="user-1",
                    account_id="account-1",
                    role=AccountRole.OWNER,
                    scopes=frozenset({"agents:read", "agents:write"}),
                )
                owner_2 = Principal(
                    user_id="user-2",
                    account_id="account-2",
                    role=AccountRole.OWNER,
                    scopes=frozenset({"agents:read", "agents:write"}),
                )
                platform_admin = PlatformPrincipal(
                    user_id="platform-admin",
                    scopes=frozenset({"platform:scenario_templates:write"}),
                )
                async with AsyncSession(bind=connection, expire_on_commit=False) as service_session:
                    async with service_session.begin():
                        with pytest.raises(AuthorizationError):
                            await create_platform_template(
                                service_session,
                                principal=PlatformPrincipal(
                                    user_id="tenant-user",
                                    scopes=frozenset(),
                                ),
                                name="Unauthorized template",
                            )
                        agent_1_snapshot = await service_session.scalar(
                            select(AgentRelease.snapshot).where(AgentRelease.id == "release-1")
                        )
                        agent_2_snapshot = await service_session.scalar(
                            select(AgentRelease.snapshot).where(AgentRelease.id == "release-2")
                        )
                        draft_1 = await service_session.get(
                            AgentDraft, {"project_id": "project-1", "agent_id": "agent-1"}
                        )
                        draft_2 = await service_session.get(
                            AgentDraft, {"project_id": "project-2", "agent_id": "agent-2"}
                        )
                        assert draft_1 is not None
                        assert draft_2 is not None
                        draft_1.config = deepcopy(agent_1_snapshot)
                        draft_2.config = deepcopy(agent_2_snapshot)
                        await service_session.flush()

                        shared_template = await create_platform_template(
                            service_session,
                            principal=platform_admin,
                            name="Shared greeting",
                        )
                        shared_draft = await create_platform_template_version(
                            service_session,
                            principal=platform_admin,
                            template_id=shared_template.id,
                            scenario_graph=project_graph,
                            kind="single",
                        )
                        with pytest.raises(LookupError):
                            await install_scenario_template(
                                service_session,
                                principal=owner_1,
                                project_id="project-1",
                                agent_id="agent-1",
                                template_id=shared_template.id,
                                version=shared_draft.version,
                            )
                        shared_version = await publish_platform_template_version(
                            service_session,
                            principal=platform_admin,
                            template_id=shared_template.id,
                            version=shared_draft.version,
                        )
                        original_template_graph = deepcopy(shared_version.scenario_graph)
                        project_template = await create_project_template(
                            service_session,
                            principal=owner_1,
                            project_id="project-1",
                            name="Project greeting",
                        )
                        project_draft = await create_project_template_version(
                            service_session,
                            principal=owner_1,
                            project_id="project-1",
                            template_id=project_template.id,
                            scenario_graph=project_graph,
                            kind="single",
                        )
                        await publish_project_template_version(
                            service_session,
                            principal=owner_1,
                            project_id="project-1",
                            template_id=project_template.id,
                            version=project_draft.version,
                        )
                        assert await list_platform_templates(service_session, principal=owner_1)
                        assert (
                            await get_platform_template(
                                service_session,
                                principal=owner_1,
                                template_id=shared_template.id,
                            )
                        )[1] == [shared_version]
                        assert (
                            await get_project_template(
                                service_session,
                                principal=owner_1,
                                project_id="project-1",
                                template_id=project_template.id,
                            )
                        )[0].id == project_template.id
                        with pytest.raises(LookupError):
                            await get_project_template(
                                service_session,
                                principal=owner_2,
                                project_id="project-2",
                                template_id=project_template.id,
                            )

                        install_1 = await install_scenario_template(
                            service_session,
                            principal=owner_1,
                            project_id="project-1",
                            agent_id="agent-1",
                            template_id=shared_template.id,
                            version=shared_version.version,
                        )
                        install_1_again = await install_scenario_template(
                            service_session,
                            principal=owner_1,
                            project_id="project-1",
                            agent_id="agent-1",
                            template_id=shared_template.id,
                            version=shared_version.version,
                        )
                        install_2 = await install_scenario_template(
                            service_session,
                            principal=owner_2,
                            project_id="project-2",
                            agent_id="agent-2",
                            template_id=shared_template.id,
                            version=shared_version.version,
                        )
                        assert install_1.installation_id != install_1_again.installation_id
                        assert install_1.copied_scenario_ids != install_1_again.copied_scenario_ids
                        assert install_1.copied_scenario_ids != install_2.copied_scenario_ids
                        project_1_graph = deepcopy(draft_1.config["scenario_graph"])
                        action_node = next(
                            node
                            for scenario in project_1_graph["scenarios"]
                            for node in scenario["nodes"]
                            if node["type"] == "action"
                        )
                        action_node["text_variants"] = ["Project-specific reply"]
                        project_1_config = {
                            **draft_1.config,
                            "scenario_graph": project_1_graph,
                        }
                        draft_1.config = project_1_config
                        project_1_release = AgentRelease(
                            id="template-test-release",
                            project_id="project-1",
                            agent_id="agent-1",
                            version=2,
                            snapshot=deepcopy(project_1_config),
                        )
                        service_session.add(project_1_release)
                        await service_session.flush()
                        agent_1 = await service_session.get(Agent, "agent-1")
                        assert agent_1 is not None
                        agent_1.active_release_id = project_1_release.id
                        await service_session.flush()
                        assert project_1_release.snapshot["scenario_graph"]["scenarios"][0][
                            "nodes"
                        ][1]["text_variants"] == ["Project-specific reply"]
                        assert (
                            await service_session.scalar(
                                select(ScenarioTemplateVersion.scenario_graph).where(
                                    ScenarioTemplateVersion.id == shared_version.id
                                )
                            )
                            == original_template_graph
                        )
                        persisted_project_2_config = await service_session.scalar(
                            select(AgentDraft.config).where(
                                AgentDraft.project_id == "project-2",
                                AgentDraft.agent_id == "agent-2",
                            )
                        )
                        assert persisted_project_2_config["scenario_graph"]["scenarios"][0][
                            "nodes"
                        ][1]["text_variants"] == ["Hello!"]

                session_row = {
                    "id": "session-1",
                    "project_id": "project-1",
                    "channel_id": "channel-1",
                    "customer_id": "customer-1",
                    "external_chat_id": "chat-1",
                    "release_id": "release-1",
                    "state": "active",
                    "variables": {},
                    "lease_fence": 0,
                    "reopen_count": 0,
                }
                await connection.execute(insert(DialogSession), session_row)
                await connection.execute(
                    insert(ChatMessage),
                    {
                        "id": "message-1",
                        "project_id": "project-1",
                        "session_id": "session-1",
                        "channel_id": "channel-1",
                        "role": "user",
                        "content": {"text": "test"},
                        "delivery_status": "received",
                    },
                )

                for statement, values in (
                    (
                        insert(DialogSession),
                        {
                            **session_row,
                            "id": "session-cross-project-channel",
                            "project_id": "project-2",
                            "channel_id": "project-1-only-channel",
                        },
                    ),
                    (
                        insert(ChatMessage),
                        {
                            "id": "message-cross-project",
                            "project_id": "project-2",
                            "session_id": "session-1",
                            "channel_id": "project-1-only-channel",
                            "role": "user",
                            "content": {"text": "test"},
                            "delivery_status": "received",
                        },
                    ),
                    (
                        insert(OutboxMessage),
                        {
                            "id": "outbox-cross-project",
                            "project_id": "project-2",
                            "channel_id": "channel-1",
                            "session_id": "session-1",
                            "idempotency_key": "cross-project",
                            "payload": {},
                        },
                    ),
                    (
                        insert(InboxEvent),
                        {
                            "id": "inbox-cross-project-channel",
                            "project_id": "project-2",
                            "channel_id": "project-1-only-channel",
                            "provider_event_id": "event-cross-project",
                            "event_type": "message",
                            "normalized_event": {},
                            "correlation_id": "correlation-1",
                        },
                    ),
                    (
                        insert(InboxEvent),
                        {
                            "id": "inbox-missing-project",
                            "project_id": "missing",
                            "channel_id": "channel-1",
                            "provider_event_id": "event-1",
                            "event_type": "message",
                            "normalized_event": {},
                            "correlation_id": "correlation-1",
                        },
                    ),
                    (
                        insert(BackgroundJob),
                        {
                            "id": "job-missing-project",
                            "project_id": "missing",
                            "queue": "inbound_dialog",
                            "kind": "process_inbound_event",
                            "payload": {},
                            "idempotency_key": "job-missing",
                            "correlation_id": "correlation-1",
                        },
                    ),
                ):
                    with pytest.raises(IntegrityError):
                        async with connection.begin_nested():
                            await connection.execute(statement, values)

                async with AsyncSession(
                    bind=connection,
                    join_transaction_mode="create_savepoint",
                    expire_on_commit=False,
                ) as db:
                    with pytest.raises(LookupError):
                        await acquire_session_lease(
                            db,
                            project_id="project-2",
                            session_id="session-1",
                            owner="wrong-project-worker",
                            lease_seconds=60,
                        )

                    context = await open_or_resume_session(
                        db,
                        project_id="project-2",
                        channel_id="channel-1",
                        customer_id="customer-1",
                        external_chat_id="chat-1",
                        worker_id="project-2-worker",
                        lease_seconds=60,
                    )
                    assert context is not None
                    assert context.project_id == "project-2"
                    assert context.session_id != "session-1"
                    assert context.release_id == "release-2"

                    with pytest.raises(RuntimeError):
                        await assert_current_fence(
                            db,
                            lease=replace(context.lease, project_id="project-1"),
                        )
                    with pytest.raises(RuntimeError):
                        await close_session(
                            db,
                            lease=replace(context.lease, session_id="session-1"),
                            reason="manual",
                            closed_by="cross-project-test",
                        )
                    assert (
                        await db.scalar(
                            select(DialogSession.state).where(DialogSession.id == "session-1")
                        )
                        == "active"
                    )

                for statement, values in (
                    (
                        insert(AccountIdentity),
                        {
                            "id": "account-identity-duplicate",
                            "account_id": "account-2",
                            "identity_provider": "bitrix",
                            "external_account_id": "22222222-2222-4222-8222-222222222222",
                        },
                    ),
                    (
                        insert(AccountMembership),
                        {
                            "id": "member-2",
                            "account_id": "account-1",
                            "user_id": "user-1",
                            "role": "admin",
                        },
                    ),
                    (
                        insert(AccountMembership),
                        {
                            "id": "member-3",
                            "account_id": "account-1",
                            "user_id": "user-2",
                            "role": "invalid",
                        },
                    ),
                    (
                        insert(AccountMembership),
                        {
                            "id": "member-unknown-user",
                            "account_id": "account-1",
                            "user_id": "unknown-user",
                            "role": "operator",
                        },
                    ),
                    (
                        insert(UserIdentity),
                        {
                            "id": "identity-duplicate",
                            "user_id": "user-2",
                            "identity_provider": "bitrix",
                            "external_user_id": "bitrix-user-1",
                        },
                    ),
                    (
                        insert(AuditLog),
                        {
                            "id": "audit-unknown-user",
                            "account_id": "account-1",
                            "project_id": "project-1",
                            "actor_id": "unknown-user",
                            "action": "test.unknown_actor",
                            "entity_type": "project",
                            "entity_id": "project-1",
                        },
                    ),
                    (
                        insert(AuditLog),
                        {
                            "id": "audit-ambiguous-actor",
                            "account_id": "account-1",
                            "project_id": "project-1",
                            "actor_id": "user-1",
                            "system_actor": "test-worker",
                            "action": "test.ambiguous_actor",
                            "entity_type": "project",
                            "entity_id": "project-1",
                        },
                    ),
                    (
                        insert(AccountEntitlement),
                        {
                            "id": "entitlement-duplicate-account",
                            "account_id": "account-1",
                        },
                    ),
                    (
                        insert(AccountEntitlement),
                        {
                            "id": "entitlement-negative-projects",
                            "account_id": "account-2",
                            "max_projects": -1,
                        },
                    ),
                    (
                        insert(AccountMembership),
                        {
                            "id": "member-4",
                            "account_id": "missing",
                            "user_id": "user-2",
                            "role": "operator",
                        },
                    ),
                    (delete(Account).where(Account.id == "account-1"), {}),
                ):
                    with pytest.raises(IntegrityError):
                        async with connection.begin_nested():
                            await connection.execute(statement, values)
                assert await connection.scalar(select(Project.id)) == "project-1"
        finally:
            try:
                if schema_created:
                    async with engine.begin() as connection:
                        await connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
            finally:
                await engine.dispose()

    asyncio.run(verify())


def test_agent_release_lifecycle_postgresql() -> None:
    import asyncio
    import os
    from datetime import UTC, datetime
    from decimal import Decimal
    from uuid import uuid4

    import pytest
    from alembic import command
    from pydantic import ValidationError
    from sqlalchemy import func, insert, select, text, update
    from sqlalchemy.exc import DBAPIError
    from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

    from ai_seller_core.core.config import Settings
    from ai_seller_core.dialog.session_service import (
        MessageInput,
        OutboundIntent,
        close_session,
        commit_internal_message,
        commit_turn,
        open_or_resume_session,
    )
    from ai_seller_core.persistence.agent_releases import (
        create_agent,
        get_agent_state,
        publish_agent_release,
        rollback_agent_release,
        save_agent_draft,
    )
    from ai_seller_core.persistence.entitlements_service import EntitlementAccessError
    from ai_seller_core.persistence.models import (
        AgentRelease,
        AgentReleaseRuntimeProjection,
        ChatMessage,
        DialogSession,
        DialogVariable,
        DomainEvent,
        LlmModel,
        OutboxMessage,
    )
    from ai_seller_core.persistence.project_service import create_project, update_project
    from ai_seller_core.persistence.session_lease import acquire_session_lease
    from ai_seller_core.scenarios.migration import migrate_agent_snapshot

    test_database_url = os.environ.pop("DATABASE_URL", None)
    try:
        database_url = Settings().database_url.get_secret_value()
    except ValidationError as error:
        if any(
            item["loc"] == ("database_url",) and item["type"] == "missing"
            for item in error.errors()
        ):
            pytest.skip("Configure DATABASE_URL for PostgreSQL tests")
        raise
    finally:
        if test_database_url is not None:
            os.environ["DATABASE_URL"] = test_database_url

    def config_for(version: int) -> dict[str, object]:
        def cursor_scenario(scenario_id: str, node_id: str) -> dict[str, object]:
            return {
                "id": scenario_id,
                "group_id": "default",
                "enabled": True,
                "priority": 10,
                "entry_node_id": "trigger",
                "nodes": [
                    {
                        "id": "trigger",
                        "type": "trigger",
                        "event": "message.received",
                    },
                    {
                        "id": node_id,
                        "type": "llm",
                        "goal": "Continue the conversation",
                        "completion_condition": "The request is complete",
                        "outcomes": [{"id": "done", "description": "Done"}],
                    },
                    {"id": "end", "type": "end"},
                ],
                "edges": [
                    {"source": "trigger", "target": node_id},
                    {"source": node_id, "target": "end", "branch": "done"},
                ],
            }

        scenarios = [cursor_scenario("old-scenario", "old-node")]
        if version == 1:
            scenarios.append(cursor_scenario("removed-scenario", "removed-node"))

        return {
            "prompt": {"text": f"prompt-{version}"},
            "tone": {"style": "clear"},
            "model_settings": {
                "model_id": "test-provider/model",
                "temperature": 0.1 * version,
            },
            "sales_rules": {"version": version},
            "functions": {"enabled": ["lookup"]},
            "response_settings": {
                "format": "plain",
                "unmatched_action": "handoff_to_operator",
                "operator_accept_timeout_seconds": 30,
                "operator_search_window_minutes": 5,
                "after_missed_action": "pause",
            },
            "scenario_graph": {
                "schema_version": 2,
                "groups": [{"id": "default", "name": "Default"}],
                "scenarios": scenarios,
            },
        }

    def legacy_config_for(version: int) -> dict[str, object]:
        config = config_for(version)
        config["scenario_graph"] = {
            "schema_version": 1,
            "groups": [],
            "scenarios": [],
        }
        return config

    async def verify() -> None:
        engine = create_async_engine(database_url, pool_size=2, max_overflow=0)
        schema = f"test_agent_releases_{uuid4().hex}"
        schema_created = False
        try:
            async with engine.begin() as connection:
                await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
            schema_created = True

            async with engine.begin() as connection:
                await connection.execute(text(f'SET LOCAL search_path TO "{schema}"'))

                def upgrade(sync_connection) -> None:
                    config = alembic_config()
                    config.attributes["connection"] = sync_connection
                    command.upgrade(config, "head")

                await connection.run_sync(upgrade)
                await connection.execute(
                    text(
                        "INSERT INTO accounts (id, status) VALUES ('agent-test-account', 'active')"
                    )
                )
                await connection.execute(
                    text(
                        "INSERT INTO projects "
                        "(id, account_id, locale, timezone, settings, status) "
                        "VALUES ('agent-test-project', 'agent-test-account', "
                        "'en-US', 'UTC', '{}'::jsonb, 'active')"
                    )
                )
                await connection.execute(
                    text(
                        "INSERT INTO channels (project_id, channel_id) "
                        "VALUES ('agent-test-project', 'agent-test-channel')"
                    )
                )
                now = datetime.now(UTC)
                plan_id = "agent-test-plan"
                features = {
                    "llm_calls_enabled": True,
                    "catalog_import_enabled": True,
                    "knowledge_base_enabled": False,
                    "multi_channel_enabled": False,
                }
                limits = {
                    "max_projects": 2,
                    "max_catalog_sources_per_project": 2,
                    "max_products_per_project": 10,
                    "max_kb_documents_per_project": 0,
                }
                await connection.execute(
                    insert(TariffPlan).values(
                        id=plan_id,
                        code=plan_id,
                        version=1,
                        name="Agent lifecycle test",
                        is_active=True,
                        included_agents=1,
                        max_agents=3,
                        features=features,
                        limits=limits,
                    )
                )
                await connection.execute(
                    insert(Subscription).values(
                        id="agent-test-subscription",
                        account_id="agent-test-account",
                        tariff_plan_id=plan_id,
                        status="active",
                        current_period_start=now - timedelta(days=1),
                        current_period_end=now + timedelta(days=30),
                        snapshot={
                            "schema_version": 1,
                            "features": features,
                            "limits": limits,
                            "included_agents": 1,
                            "max_agents": 3,
                        },
                    )
                )
                await connection.execute(
                    insert(DancoinBalance).values(
                        account_id="agent-test-account",
                        grant_balance=Decimal("3.00"),
                    )
                )
                await connection.execute(
                    insert(LlmModel),
                    {
                        "id": "agent-test-model",
                        "model_id": "test-provider/model",
                        "version": 1,
                        "name": "Agent lifecycle test model",
                        "input_price_per_1k": Decimal("0.00100000"),
                        "output_price_per_1k": Decimal("0.00200000"),
                        "is_active": True,
                    },
                )

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    db.add(User(id="agent-test-owner"))
                    await db.flush()
                    principal = Principal(
                        user_id="agent-test-owner",
                        account_id="agent-test-account",
                        role=AccountRole.OWNER,
                        scopes=frozenset(),
                    )
                    created_project = await create_project(
                        db,
                        principal=principal,
                        locale="ru-RU",
                        timezone="Europe/Moscow",
                    )
                    created_project_id = str(created_project.id)
                    assert created_project.settings == {}
                    await update_project(
                        db,
                        principal=principal,
                        project_id=created_project.id,
                        locale="en-US",
                    )
                    assert created_project.locale == "en-US"
                    with pytest.raises(EntitlementAccessError) as project_limit_error:
                        await create_project(
                            db,
                            principal=principal,
                            locale="en-US",
                            timezone="UTC",
                        )
                    assert project_limit_error.value.code == "project_limit_exceeded"

                    with pytest.raises(LookupError, match="Project not found"):
                        await create_agent(
                            db,
                            principal=Principal(
                                user_id="foreign-owner",
                                account_id="foreign-account",
                                role=AccountRole.OWNER,
                                scopes=frozenset(),
                            ),
                            project_id="agent-test-project",
                        )
                    agent = await create_agent(
                        db,
                        principal=principal,
                        project_id="agent-test-project",
                    )
                    agent_slot = await db.get(AgentSlot, "agent-test-project")
                    assert agent_slot is not None
                    assert agent_slot.used_slots == 1

                    idempotency_now = datetime.now(UTC)
                    idempotency_calls = {"count": 0}

                    async def first_idempotent_action() -> dict[str, str]:
                        idempotency_calls["count"] += 1
                        return {"result": "first"}

                    first_response, first_replay = await execute_idempotently(
                        db,
                        scope="account:agent-test-account",
                        operation="test.agent.create",
                        key="agent-create-key",
                        request_data={"project_id": "agent-test-project"},
                        action=first_idempotent_action,
                        now=idempotency_now,
                    )
                    assert first_response == {"result": "first"}
                    assert not first_replay

                    async def unexpected_action() -> dict[str, str]:
                        raise AssertionError("an unexpired replay must not execute again")

                    replay_response, replayed = await execute_idempotently(
                        db,
                        scope="account:agent-test-account",
                        operation="test.agent.create",
                        key="agent-create-key",
                        request_data={"project_id": "agent-test-project"},
                        action=unexpected_action,
                        now=idempotency_now + timedelta(days=29),
                    )
                    assert replay_response == first_response
                    assert replayed

                    with pytest.raises(IdempotencyConflictError):
                        await execute_idempotently(
                            db,
                            scope="account:agent-test-account",
                            operation="test.agent.create",
                            key="agent-create-key",
                            request_data={"project_id": "different-project"},
                            action=unexpected_action,
                            now=idempotency_now + timedelta(days=29),
                        )

                    async def expired_action() -> dict[str, str]:
                        idempotency_calls["count"] += 1
                        return {"result": "second"}

                    expired_response, expired_replay = await execute_idempotently(
                        db,
                        scope="account:agent-test-account",
                        operation="test.agent.create",
                        key="agent-create-key",
                        request_data={"project_id": "agent-test-project"},
                        action=expired_action,
                        now=idempotency_now + timedelta(days=31),
                    )
                    assert expired_response == {"result": "second"}
                    assert not expired_replay
                    assert idempotency_calls["count"] == 2

                    with pytest.raises(ValueError, match="excluded field"):
                        await save_agent_draft(
                            db,
                            principal=principal,
                            project_id="agent-test-project",
                            expected_revision=1,
                            config={
                                **config_for(1),
                                "model_settings": {
                                    "temperature": 0.1,
                                    "api_key": "test-placeholder",
                                },
                            },
                        )
                    layout = {
                        "schema_version": 1,
                        "nodes": {"trigger-1": {"position": {"x": 25, "y": 50}}},
                        "viewport": {"x": 0, "y": 0, "zoom": 1},
                    }
                    await save_agent_draft(
                        db,
                        principal=principal,
                        project_id="agent-test-project",
                        config=config_for(1),
                        expected_revision=1,
                        layout=layout,
                    )
                    draft = await db.get(
                        AgentDraft,
                        ("agent-test-project", agent.id),
                    )
                    assert draft is not None
                    assert draft.layout == layout
                    assert draft.revision == 2
                    await save_agent_draft(
                        db,
                        principal=principal,
                        project_id="agent-test-project",
                        config=config_for(1),
                        expected_revision=2,
                    )
                    assert draft.layout == layout
                    assert draft.revision == 3
                    await save_agent_draft(
                        db,
                        principal=principal,
                        project_id="agent-test-project",
                        config=config_for(1),
                        expected_revision=3,
                        layout={},
                    )
                    assert draft.layout == {}
                    assert draft.revision == 4
                    await save_agent_draft(
                        db,
                        principal=principal,
                        project_id="agent-test-project",
                        config=config_for(1),
                        expected_revision=4,
                        layout=layout,
                    )
                    assert draft.revision == 5

                    from ai_seller_core.persistence.agent_releases import (
                        AgentDraftRevisionConflictError,
                    )

                    saved_config = draft.config
                    saved_layout = draft.layout
                    with pytest.raises(AgentDraftRevisionConflictError):
                        await save_agent_draft(
                            db,
                            principal=principal,
                            project_id="agent-test-project",
                            config=config_for(2),
                            expected_revision=4,
                        )
                    assert draft.revision == 5
                    assert draft.config == saved_config
                    assert draft.layout == saved_layout

                    retention_now = datetime.now(UTC)
                    expired_test_session = AgentTestSession(
                        id=str(uuid4()),
                        project_id="agent-test-project",
                        agent_id=agent.id,
                        created_by_user_id=principal.user_id,
                        current_run_id=str(uuid4()),
                        last_activity_at=retention_now - timedelta(days=8),
                    )
                    db.add(expired_test_session)
                    await db.flush()
                    expired_test_message = AgentTestMessage(
                        id=str(uuid4()),
                        test_session_id=expired_test_session.id,
                        run_id=expired_test_session.current_run_id,
                        role="assistant",
                        content="Test response",
                        status="succeeded",
                        draft_revision=draft.revision,
                        created_at=retention_now - timedelta(days=8),
                    )
                    db.add(expired_test_message)
                    await db.flush()
                    assert await purge_expired_test_sessions(db, now=retention_now) == 1
                    assert (
                        await db.scalar(
                            select(AgentTestSession.id).where(
                                AgentTestSession.id == expired_test_session.id
                            )
                        )
                        is None
                    )
                    assert (
                        await db.scalar(
                            select(AgentTestMessage.id).where(
                                AgentTestMessage.id == expired_test_message.id
                            )
                        )
                        is None
                    )

                    retained_test_session = AgentTestSession(
                        id=str(uuid4()),
                        project_id="agent-test-project",
                        agent_id=agent.id,
                        created_by_user_id=principal.user_id,
                        current_run_id=str(uuid4()),
                        last_activity_at=retention_now - timedelta(days=6),
                    )
                    db.add(retained_test_session)
                    await db.flush()
                    assert await purge_expired_test_sessions(db, now=retention_now) == 0
                    assert (
                        await db.scalar(
                            select(AgentTestSession.id).where(
                                AgentTestSession.id == retained_test_session.id
                            )
                        )
                        == retained_test_session.id
                    )

                    with pytest.raises(IntegrityError):
                        async with db.begin_nested():
                            db.add(
                                AgentTestSession(
                                    id=str(uuid4()),
                                    project_id="agent-test-project",
                                    agent_id=agent.id,
                                    created_by_user_id=principal.user_id,
                                    current_run_id=str(uuid4()),
                                )
                            )
                            await db.flush()

                    release_1 = await publish_agent_release(
                        db,
                        principal=principal,
                        project_id="agent-test-project",
                    )
                    expected_release_1, _ = migrate_agent_snapshot(config_for(1))
                    expected_release_1["model_price_versions"] = {
                        "test-provider/model": 1
                    }
                    assert release_1.snapshot == expected_release_1
                    release_1_projection = await db.scalar(
                        select(AgentReleaseRuntimeProjection).where(
                            AgentReleaseRuntimeProjection.release_id == release_1.id,
                            AgentReleaseRuntimeProjection.target_schema_version == 2,
                        )
                    )
                    assert release_1_projection is not None
                    assert release_1_projection.status == "valid"
                    assert release_1_projection.source_snapshot_hash
                    assert release_1_projection.projection == release_1.snapshot
                    with pytest.raises(DBAPIError):
                        async with db.begin_nested():
                            await db.execute(
                                update(AgentReleaseRuntimeProjection)
                                .where(
                                    AgentReleaseRuntimeProjection.release_id == release_1.id,
                                    AgentReleaseRuntimeProjection.target_schema_version == 2,
                                )
                                .values(status="failed")
                            )

                    legacy_release = AgentRelease(
                        id=str(uuid4()),
                        project_id=release_1.project_id,
                        agent_id=release_1.agent_id,
                        version=100,
                        snapshot=legacy_config_for(1),
                    )
                    db.add(legacy_release)
                    await db.flush()
                    legacy_projection = await prepare_release_runtime_projection(db, legacy_release)
                    assert legacy_release.snapshot == legacy_config_for(1)
                    assert legacy_projection.status == "valid"
                    assert legacy_projection.migration_chain == ["v1->v2"]
                    assert (
                        legacy_projection.projection
                        == migrate_agent_snapshot(legacy_config_for(1))[0]
                    )
                    release_1_id = release_1.id

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    existing_context = await open_or_resume_session(
                        db,
                        project_id="agent-test-project",
                        channel_id="agent-test-channel",
                        customer_id="agent-test-customer",
                        external_chat_id="agent-test-chat-before-release-2",
                        worker_id="agent-test-worker",
                        lease_seconds=60,
                    )
                    assert existing_context is not None
                    assert existing_context.release_id == release_1_id
                    existing_dialog = await db.get(DialogSession, existing_context.session_id)
                    assert existing_dialog is not None
                    existing_dialog.active_scenario_id = "old-scenario"
                    existing_dialog.active_node_id = "old-node"
                    existing_dialog.variables = {"preserved": True}
                    initial_existing_version = existing_dialog.version
                    incompatible_context = await open_or_resume_session(
                        db,
                        project_id="agent-test-project",
                        channel_id="agent-test-channel",
                        customer_id="agent-test-customer",
                        external_chat_id="agent-test-chat-incompatible-cursor",
                        worker_id="agent-test-worker",
                        lease_seconds=60,
                    )
                    assert incompatible_context is not None
                    assert incompatible_context.release_id == release_1_id
                    incompatible_dialog = await db.get(
                        DialogSession,
                        incompatible_context.session_id,
                    )
                    assert incompatible_dialog is not None
                    incompatible_dialog.active_scenario_id = "removed-scenario"
                    incompatible_dialog.active_node_id = "removed-node"

            barrier = asyncio.Barrier(2)

            async def publish_next_release() -> str:
                async with AsyncSession(engine) as db:
                    async with db.begin():
                        await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                        await barrier.wait()
                        _agent, current_draft = await get_agent_state(
                            db,
                            principal=principal,
                            project_id="agent-test-project",
                        )
                        await save_agent_draft(
                            db,
                            principal=principal,
                            project_id="agent-test-project",
                            config=config_for(2),
                            expected_revision=current_draft.revision,
                        )
                        release = await publish_agent_release(
                            db,
                            principal=principal,
                            project_id="agent-test-project",
                        )
                        return release.id

            async def create_concurrent_session() -> tuple[str, str]:
                async with AsyncSession(engine) as db:
                    async with db.begin():
                        await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                        await barrier.wait()
                        context = await open_or_resume_session(
                            db,
                            project_id="agent-test-project",
                            channel_id="agent-test-channel",
                            customer_id="agent-test-customer",
                            external_chat_id="agent-test-chat",
                            worker_id="agent-test-worker",
                            lease_seconds=60,
                        )
                        assert context is not None
                        return context.session_id, context.release_id

            release_2_id, (session_id, pinned_release_id) = await asyncio.gather(
                publish_next_release(),
                create_concurrent_session(),
            )
            assert pinned_release_id in {release_1_id, release_2_id}

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    release_2_context = await open_or_resume_session(
                        db,
                        project_id="agent-test-project",
                        channel_id="agent-test-channel",
                        customer_id="agent-test-customer",
                        external_chat_id="agent-test-chat-after-release-2",
                        worker_id="agent-test-worker",
                        lease_seconds=60,
                    )
                    assert release_2_context is not None
                    assert release_2_context.release_id == release_2_id

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    existing_dialog = await db.scalar(
                        select(DialogSession)
                        .where(DialogSession.id == existing_context.session_id)
                        .with_for_update()
                    )
                    assert existing_dialog is not None
                    existing_dialog.lease_owner = None
                    existing_dialog.lease_until = None
                    assert existing_dialog.release_id == release_2_id
                    assert existing_dialog.version == initial_existing_version + 1
                    assert existing_dialog.active_scenario_id == "old-scenario"
                    assert existing_dialog.active_node_id == "old-node"
                    incompatible_dialog = await db.get(
                        DialogSession,
                        incompatible_context.session_id,
                    )
                    assert incompatible_dialog is not None
                    assert incompatible_dialog.release_id == release_2_id
                    assert incompatible_dialog.active_scenario_id is None
                    assert incompatible_dialog.active_node_id is None
                    existing_dialog.release_id = release_1_id
                    existing_dialog.active_scenario_id = "stale-scenario"
                    existing_dialog.active_node_id = "stale-node"
                    previous_version = existing_dialog.version
                    previous_state = existing_dialog.state
                    previous_variables = dict(existing_dialog.variables)
                    messages_before_switch = await db.scalar(
                        select(func.count())
                        .select_from(ChatMessage)
                        .where(ChatMessage.session_id == existing_context.session_id)
                    )
                    resumed_context = await open_or_resume_session(
                        db,
                        project_id="agent-test-project",
                        channel_id="agent-test-channel",
                        customer_id="agent-test-customer",
                        external_chat_id="agent-test-chat-before-release-2",
                        worker_id="agent-test-worker",
                        lease_seconds=60,
                    )
                    assert resumed_context is not None
                    assert resumed_context.session_id == existing_context.session_id
                    assert resumed_context.release_id == release_2_id
                    assert resumed_context.active_scenario_id is None
                    assert resumed_context.active_node_id is None
                    assert existing_dialog.version == previous_version + 1
                    assert existing_dialog.state == previous_state
                    assert existing_dialog.variables == previous_variables
                    messages_after_switch = await db.scalar(
                        select(func.count())
                        .select_from(ChatMessage)
                        .where(ChatMessage.session_id == existing_context.session_id)
                    )
                    assert messages_after_switch == messages_before_switch

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    expected_release_2, _ = migrate_agent_snapshot(config_for(2))
                    expected_release_2["model_price_versions"] = {
                        "test-provider/model": 1
                    }
                    for release_id, expected_snapshot in (
                        (release_1_id, expected_release_1),
                        (release_2_id, expected_release_2),
                    ):
                        release = await db.scalar(
                            select(AgentRelease).where(AgentRelease.id == release_id)
                        )
                        assert release is not None
                        assert release.snapshot == expected_snapshot
                        with pytest.raises(DBAPIError):
                            async with db.begin_nested():
                                await db.execute(
                                    update(AgentRelease)
                                    .where(AgentRelease.id == release_id)
                                    .values(snapshot=config_for(99))
                                )
                    existing_release_id = await db.scalar(
                        select(DialogSession.release_id).where(
                            DialogSession.id == existing_context.session_id
                        )
                    )
                    assert existing_release_id == release_2_id

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    await rollback_agent_release(
                        db,
                        principal=principal,
                        project_id="agent-test-project",
                        release_id=release_1_id,
                    )
                    new_context = await open_or_resume_session(
                        db,
                        project_id="agent-test-project",
                        channel_id="agent-test-channel",
                        customer_id="agent-test-customer",
                        external_chat_id="agent-test-chat-after-rollback",
                        worker_id="agent-test-worker",
                        lease_seconds=60,
                    )
                    assert new_context is not None
                    assert new_context.release_id == release_1_id
                    existing_dialog = await db.scalar(
                        select(DialogSession)
                        .where(DialogSession.id == existing_context.session_id)
                        .with_for_update()
                    )
                    assert existing_dialog is not None
                    existing_dialog.lease_owner = None
                    existing_dialog.lease_until = None
                    reverted_context = await open_or_resume_session(
                        db,
                        project_id="agent-test-project",
                        channel_id="agent-test-channel",
                        customer_id="agent-test-customer",
                        external_chat_id="agent-test-chat-before-release-2",
                        worker_id="agent-test-worker",
                        lease_seconds=60,
                    )
                    assert reverted_context is not None
                    assert reverted_context.session_id == existing_context.session_id
                    assert reverted_context.release_id == release_1_id
                    old_dialog_release_id = await db.scalar(
                        select(DialogSession.release_id).where(
                            DialogSession.id == existing_context.session_id
                        )
                    )
                    assert old_dialog_release_id == release_1_id
                    second_release_dialog_id = await db.scalar(
                        select(DialogSession.release_id).where(
                            DialogSession.id == release_2_context.session_id
                        )
                    )
                    assert second_release_dialog_id == release_1_id
                    existing_release_id = await db.scalar(
                        select(DialogSession.release_id).where(DialogSession.id == session_id)
                    )
                    assert existing_release_id == release_1_id

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    initial_context = await open_or_resume_session(
                        db,
                        project_id="agent-test-project",
                        channel_id="agent-test-channel",
                        customer_id="fence-test-customer",
                        external_chat_id="fence-test-chat",
                        worker_id="fence-worker-a",
                        lease_seconds=60,
                        correlation_id="fence-session-opened",
                    )
                    assert initial_context is not None
                    await commit_turn(
                        db,
                        lease=initial_context.lease,
                        inbound=MessageInput(
                            role="user",
                            content={"text": "first turn"},
                            external_message_id="fence-message-1",
                        ),
                        outbound=(MessageInput(role="assistant", content={"text": "first reply"}),),
                        outbox=(
                            OutboundIntent(
                                payload={"text": "first reply"},
                                idempotency_key="fence-outbox-1",
                                correlation_id="fence-turn-1",
                            ),
                        ),
                        correlation_id="fence-turn-1",
                        active_scenario_id="scenario-llm",
                        active_node_id="llm-collect",
                        variable_updates=(
                            DialogVariableUpdate(
                                key="product_type",
                                value_type="string",
                                value="boots",
                                source_scenario_id="scenario-llm",
                                source_node_id="llm-collect",
                            ),
                        ),
                    )
                    persisted_dialog = await db.get(DialogSession, initial_context.session_id)
                    assert persisted_dialog is not None
                    assert persisted_dialog.active_scenario_id == "scenario-llm"
                    assert persisted_dialog.active_node_id == "llm-collect"
                    persisted_variable = await db.scalar(
                        select(DialogVariable).where(
                            DialogVariable.session_id == initial_context.session_id,
                            DialogVariable.key == "product_type",
                        )
                    )
                    assert persisted_variable is not None
                    assert persisted_variable.value_jsonb == "boots"
                    stale_session_id = initial_context.session_id
                    stale_lease = initial_context.lease

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    await db.execute(
                        update(DialogSession)
                        .where(DialogSession.id == stale_session_id)
                        .values(lease_until=datetime.now(UTC) - timedelta(seconds=1))
                    )
                    current_lease = await acquire_session_lease(
                        db,
                        project_id="agent-test-project",
                        session_id=stale_session_id,
                        owner="fence-worker-b",
                        lease_seconds=60,
                    )
                    assert current_lease is not None
                    assert current_lease.fence == stale_lease.fence + 1

            async def session_counts(db: AsyncSession) -> tuple[int, int, int]:
                return (
                    await db.scalar(
                        select(func.count())
                        .select_from(ChatMessage)
                        .where(ChatMessage.session_id == stale_session_id)
                    ),
                    await db.scalar(
                        select(func.count())
                        .select_from(OutboxMessage)
                        .where(OutboxMessage.session_id == stale_session_id)
                    ),
                    await db.scalar(
                        select(func.count())
                        .select_from(DomainEvent)
                        .where(DomainEvent.session_id == stale_session_id)
                    ),
                )

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    counts_before_stale_commit = await session_counts(db)

            with pytest.raises(RuntimeError, match="fenced"):
                async with AsyncSession(engine) as db:
                    async with db.begin():
                        await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                        await db.execute(
                            update(DialogSession)
                            .where(DialogSession.id == stale_session_id)
                            .values(variables={"must_rollback": True})
                        )
                        await commit_turn(
                            db,
                            lease=stale_lease,
                            inbound=MessageInput(
                                role="user",
                                content={"text": "stale turn"},
                                external_message_id="fence-message-stale",
                            ),
                            outbound=(
                                MessageInput(
                                    role="assistant",
                                    content={"text": "must not be saved"},
                                ),
                            ),
                            outbox=(
                                OutboundIntent(
                                    payload={"text": "must not be sent"},
                                    idempotency_key="fence-outbox-stale",
                                    correlation_id="fence-turn-stale",
                                ),
                            ),
                            correlation_id="fence-turn-stale",
                        )

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    counts_after_stale_commit = await session_counts(db)
                    stale_dialog = await db.get(DialogSession, stale_session_id)
                    assert counts_after_stale_commit == counts_before_stale_commit
                    assert stale_dialog is not None
                    assert stale_dialog.variables == {"product_type": "boots"}
                    assert stale_dialog.version == 1
                    assert stale_dialog.lease_owner == "fence-worker-b"
                    assert stale_dialog.lease_fence == current_lease.fence

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    await close_session(
                        db,
                        lease=current_lease,
                        reason="manual",
                        closed_by="fence-test",
                        correlation_id="fence-session-closed",
                    )

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    reopened_context = await open_or_resume_session(
                        db,
                        project_id="agent-test-project",
                        channel_id="agent-test-channel",
                        customer_id="fence-test-customer",
                        external_chat_id="fence-test-chat",
                        worker_id="fence-worker-c",
                        lease_seconds=60,
                        correlation_id="fence-session-reopened",
                    )
                    assert reopened_context is not None
                    assert reopened_context.session_id == stale_session_id
                    assert reopened_context.release_id == initial_context.release_id
                    assert reopened_context.active_scenario_id == "scenario-llm"
                    assert reopened_context.active_node_id == "llm-collect"
                    assert reopened_context.variables["product_type"] == "boots"
                    await commit_turn(
                        db,
                        lease=reopened_context.lease,
                        inbound=MessageInput(
                            role="user",
                            content={"text": "after reopen"},
                            external_message_id="fence-message-2",
                        ),
                        outbound=(
                            MessageInput(
                                role="assistant",
                                content={"text": "second reply"},
                            ),
                        ),
                        outbox=(
                            OutboundIntent(
                                payload={"text": "second reply"},
                                idempotency_key="fence-outbox-2",
                                correlation_id="fence-turn-2",
                            ),
                        ),
                        correlation_id="fence-turn-2",
                        active_scenario_id=None,
                        active_node_id=None,
                        update_llm_cursor=True,
                        variable_updates=(
                            DialogVariableUpdate(
                                key="product_type",
                                value_type="string",
                                value="buyer@example.com",
                                source_scenario_id="scenario-llm",
                                source_node_id="llm-collect",
                            ),
                        ),
                    )
                    committed_dialog = await db.get(DialogSession, stale_session_id)
                    assert committed_dialog is not None
                    assert (
                        committed_dialog.variables["product_type"]
                        == "[REDACTED_EMAIL]"
                    )
                    remaining_variable = await db.scalar(
                        select(DialogVariable).where(
                            DialogVariable.session_id == stale_session_id,
                            DialogVariable.key == "product_type",
                        )
                    )
                    assert remaining_variable is not None
                    assert remaining_variable.value_jsonb == "[REDACTED_EMAIL]"

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    counts_before_duplicate = await session_counts(db)
                    dialog = await db.get(DialogSession, stale_session_id)
                    assert dialog is not None
                    assert dialog.state == "active"
                    assert dialog.release_id == initial_context.release_id
                    assert dialog.reopen_count == 1
                    assert dialog.version == 4
                    assert counts_before_duplicate == (4, 2, 5)
                    reopened_event = await db.scalar(
                        select(DomainEvent).where(
                            DomainEvent.session_id == stale_session_id,
                            DomainEvent.event_type == "dialog.session_reopened",
                        )
                    )
                    assert reopened_event is not None
                    assert reopened_event.payload["previous_close_reason"] == "manual"
                    assert reopened_event.payload["previous_closed_by"] == "fence-test"

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    duplicate_context = await open_or_resume_session(
                        db,
                        project_id="agent-test-project",
                        channel_id="agent-test-channel",
                        customer_id="fence-test-customer",
                        external_chat_id="fence-test-chat",
                        worker_id="fence-worker-d",
                        lease_seconds=60,
                        correlation_id="fence-duplicate",
                    )
                    assert duplicate_context is not None
                    duplicate_result = await commit_turn(
                        db,
                        lease=duplicate_context.lease,
                        inbound=MessageInput(
                            role="user",
                            content={"text": "after reopen"},
                            external_message_id="fence-message-2",
                        ),
                        outbound=(
                            MessageInput(
                                role="assistant",
                                content={"text": "duplicate response"},
                            ),
                        ),
                        outbox=(
                            OutboundIntent(
                                payload={"text": "duplicate response"},
                                idempotency_key="fence-outbox-duplicate",
                                correlation_id="fence-turn-duplicate",
                            ),
                        ),
                        correlation_id="fence-turn-duplicate",
                    )
                    assert duplicate_result.duplicate

            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    assert await session_counts(db) == counts_before_duplicate
                    dialog = await db.get(DialogSession, stale_session_id)
                    assert dialog is not None
                    assert dialog.reopen_count == 1
                    assert dialog.version == 4
            async with AsyncSession(engine) as db:
                async with db.begin():
                    await db.execute(text(f'SET LOCAL search_path TO "{schema}"'))
                    internal_context = await open_or_resume_session(
                        db,
                        project_id="agent-test-project",
                        channel_id="agent-test-channel",
                        customer_id="fence-test-customer",
                        external_chat_id="fence-test-chat",
                        worker_id="fence-worker-internal",
                        lease_seconds=60,
                        correlation_id="fence-internal-message",
                    )
                    assert internal_context is not None
                    internal_message = await commit_internal_message(
                        db,
                        lease=internal_context.lease,
                        message=MessageInput(
                            role="system",
                            content={"text": "Contact buyer@example.com"},
                            external_message_id="fence-internal-redaction",
                        ),
                        correlation_id="fence-internal-message",
                    )
                    assert internal_message.content == {
                        "text": "Contact [REDACTED_EMAIL]"
                    }

            from copy import deepcopy
            from types import SimpleNamespace

            import httpx
            from fastapi import FastAPI
            from pydantic import SecretStr

            from ai_seller_core.api.auth import get_current_principal
            from ai_seller_core.api.error_handlers import register_exception_handlers
            from ai_seller_core.api.v1.router import router as v1_router
            from ai_seller_core.core.config import get_settings
            from ai_seller_core.persistence.base import get_session

            api_principal = Principal(
                user_id=principal.user_id,
                account_id=principal.account_id,
                role=principal.role,
                scopes=frozenset({"agents:read", "agents:write"}),
            )
            platform_api_key = "postgres-template-test-platform-key-32-chars"
            api_settings = SimpleNamespace(platform_admin_api_key=SecretStr(platform_api_key))
            app = FastAPI()
            register_exception_handlers(app)
            app.include_router(v1_router)

            api_connection = await engine.connect()
            api_transaction = await api_connection.begin()
            try:
                await api_connection.execute(text(f'SET LOCAL search_path TO "{schema}"'))

                async def override_session():
                    async with AsyncSession(
                        bind=api_connection,
                        expire_on_commit=False,
                        join_transaction_mode="create_savepoint",
                    ) as api_db:
                        yield api_db

                app.dependency_overrides[get_session] = override_session
                app.dependency_overrides[get_settings] = lambda: api_settings
                app.dependency_overrides[get_current_principal] = lambda: api_principal

                graph_v1 = {
                    "schema_version": 1,
                    "groups": [{"id": "greetings", "name": "Greetings v1"}],
                    "scenarios": [
                        {
                            "id": "greeting",
                            "group_id": "greetings",
                            "enabled": True,
                            "priority": 100,
                            "entry_node_id": "trigger",
                            "nodes": [
                                {
                                    "id": "trigger",
                                    "type": "trigger",
                                    "event": "message.received",
                                },
                                {"id": "end", "type": "end"},
                            ],
                            "edges": [{"source": "trigger", "target": "end"}],
                        }
                    ],
                }
                tenant_headers = {"Authorization": "Bearer test-tenant-token"}
                template_headers = {
                    "Authorization": f"Bearer {platform_api_key}",
                    "Idempotency-Key": "template-create-v1",
                }
                async with httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://test",
                ) as client:
                    response = await client.post(
                        "/api/v1/platform/templates",
                        json={"name": "Lifecycle template"},
                        headers=template_headers,
                    )
                    assert response.status_code == 201, response.text
                    template_id = response.json()["id"]
                    created_template = response.json()

                    replay = await client.post(
                        "/api/v1/platform/templates",
                        json={"name": "Lifecycle template"},
                        headers=template_headers,
                    )
                    assert replay.status_code == 201, replay.text
                    assert replay.json() == created_template

                    conflict = await client.post(
                        "/api/v1/platform/templates",
                        json={"name": "Different template body"},
                        headers=template_headers,
                    )
                    assert conflict.status_code == 409, conflict.text

                    response = await client.post(
                        f"/api/v1/platform/templates/{template_id}/versions",
                        json={"scenario_graph": graph_v1, "kind": "single"},
                        headers={
                            "Authorization": f"Bearer {platform_api_key}",
                            "Idempotency-Key": "template-version-v1",
                        },
                    )
                    assert response.status_code == 201, response.text
                    assert response.json()["version"] == 1
                    stored_graph_v1 = response.json()["scenario_graph"]

                    response = await client.post(
                        f"/api/v1/platform/templates/{template_id}/publish",
                        json={"version": 1},
                        headers={
                            "Authorization": f"Bearer {platform_api_key}",
                            "Idempotency-Key": "template-publish-v1",
                        },
                    )
                    assert response.status_code == 200, response.text

                    project_b_id = str(uuid4())
                    await api_connection.execute(
                        text(
                            "INSERT INTO projects "
                            "(id, account_id, locale, timezone, settings, status) "
                            "VALUES (:id, :account_id, 'ru-RU', 'UTC', '{}'::jsonb, 'active')"
                        ),
                        {"id": project_b_id, "account_id": api_principal.account_id},
                    )

                    project_id = created_project_id
                    response = await client.post(
                        f"/api/v1/projects/{project_id}/agent",
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "template-agent-create",
                        },
                    )
                    assert response.status_code == 201, response.text
                    agent_id = response.json()["id"]

                    response = await client.patch(
                        f"/api/v1/projects/{project_id}/agent/draft",
                        json={"config": config_for(1)},
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "agent-draft-initialize",
                            "If-Match": '"1"',
                        },
                    )
                    assert response.status_code == 200, response.text

                    response = await client.post(
                        f"/api/v1/projects/{project_id}/agent/draft/"
                        "template-installations",
                        json={"template_id": template_id, "version": 1},
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "template-install-v1",
                        },
                    )
                    assert response.status_code == 201, response.text
                    installation_a = response.json()

                    response = await client.get(
                        f"/api/v1/projects/{project_id}/agent",
                        headers=tenant_headers,
                    )
                    assert response.status_code == 200, response.text
                    draft_v1 = response.json()["draft_config"]
                    assert any(
                        group["name"] == "Greetings v1"
                        for group in draft_v1["scenario_graph"]["groups"]
                    )
                    greetings_group_a = next(
                        group
                        for group in draft_v1["scenario_graph"]["groups"]
                        if group["name"] == "Greetings v1"
                    )
                    assert greetings_group_a["id"] != "greetings"

                    response = await client.post(
                        f"/api/v1/projects/{project_b_id}/agent",
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "template-agent-create-b",
                        },
                    )
                    assert response.status_code == 201, response.text
                    agent_b_id = response.json()["id"]

                    response = await client.patch(
                        f"/api/v1/projects/{project_b_id}/agent/draft",
                        json={"config": config_for(1)},
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "agent-draft-initialize-b",
                            "If-Match": '"1"',
                        },
                    )
                    assert response.status_code == 200, response.text

                    response = await client.post(
                        f"/api/v1/projects/{project_b_id}/agent/draft/"
                        "template-installations",
                        json={"template_id": template_id, "version": 1},
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "template-install-b-v1",
                        },
                    )
                    assert response.status_code == 201, response.text
                    installation_b = response.json()

                    response = await client.get(
                        f"/api/v1/projects/{project_b_id}/agent",
                        headers=tenant_headers,
                    )
                    assert response.status_code == 200, response.text
                    draft_b_v1 = response.json()["draft_config"]
                    assert any(
                        group["name"] == "Greetings v1"
                        for group in draft_b_v1["scenario_graph"]["groups"]
                    )
                    greetings_group_b = next(
                        group
                        for group in draft_b_v1["scenario_graph"]["groups"]
                        if group["name"] == "Greetings v1"
                    )
                    assert greetings_group_a["id"] != greetings_group_b["id"]
                    assert set(installation_a["copied_scenario_ids"]).isdisjoint(
                        installation_b["copied_scenario_ids"]
                    )

                    read_only_principal = Principal(
                        user_id=api_principal.user_id,
                        account_id=api_principal.account_id,
                        role=api_principal.role,
                        scopes=frozenset({"agents:read"}),
                    )
                    app.dependency_overrides[get_current_principal] = lambda: read_only_principal
                    response = await client.post(
                        f"/api/v1/projects/{project_id}/scenario-templates",
                        json={"name": "Forbidden template"},
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "project-template-forbidden",
                        },
                    )
                    assert response.status_code == 403, response.text
                    app.dependency_overrides[get_current_principal] = lambda: api_principal

                    response = await client.post(
                        f"/api/v1/projects/{project_id}/scenario-templates",
                        json={"name": "Private template A"},
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "project-template-create-a",
                        },
                    )
                    assert response.status_code == 201, response.text
                    project_template_id = response.json()["id"]

                    response = await client.patch(
                        f"/api/v1/projects/{project_id}/scenario-templates/{project_template_id}",
                        json={"name": "Private template A updated"},
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "project-template-update-a",
                        },
                    )
                    assert response.status_code == 200, response.text
                    assert response.json()["name"] == "Private template A updated"

                    response = await client.post(
                        f"/api/v1/projects/{project_id}/scenario-templates/"
                        f"{project_template_id}/versions",
                        json={"scenario_graph": graph_v1, "kind": "single"},
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "project-template-version-a-v1",
                        },
                    )
                    assert response.status_code == 201, response.text

                    project_publish_headers = {
                        **tenant_headers,
                        "Idempotency-Key": "project-template-publish-a-v1",
                    }
                    response = await client.post(
                        f"/api/v1/projects/{project_id}/scenario-templates/"
                        f"{project_template_id}/publish",
                        json={"version": 1},
                        headers=project_publish_headers,
                    )
                    assert response.status_code == 200, response.text
                    assert response.json()["status"] == "published"

                    replay = await client.post(
                        f"/api/v1/projects/{project_id}/scenario-templates/"
                        f"{project_template_id}/publish",
                        json={"version": 1},
                        headers=project_publish_headers,
                    )
                    assert replay.status_code == 200, replay.text
                    assert replay.json() == response.json()

                    response = await client.get(
                        f"/api/v1/projects/{project_b_id}/scenario-templates",
                        headers=tenant_headers,
                    )
                    assert response.status_code == 200, response.text
                    assert project_template_id not in {
                        template["id"] for template in response.json()["items"]
                    }

                    response = await client.get(
                        f"/api/v1/projects/{project_b_id}/scenario-templates/{project_template_id}",
                        headers=tenant_headers,
                    )
                    assert response.status_code == 404, response.text
                    assert response.json()["error"]["code"] == "not_found"

                    response = await client.post(
                        f"/api/v1/projects/{project_b_id}/agent/draft/"
                        "template-installations",
                        json={"template_id": project_template_id, "version": 1},
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "cross-project-private-install",
                        },
                    )
                    assert response.status_code == 404, response.text

                    agent_template_response = await client.post(
                        "/api/v1/platform/templates",
                        json={"name": "Complete agent", "template_type": "agent"},
                        headers={
                            "Authorization": f"Bearer {platform_api_key}",
                            "Idempotency-Key": "typed-agent-template-create",
                        },
                    )
                    assert agent_template_response.status_code == 201, agent_template_response.text
                    agent_template_id = agent_template_response.json()["id"]
                    assert agent_template_response.json()["template_type"] == "agent"

                    agent_version_response = await client.post(
                        f"/api/v1/platform/templates/{agent_template_id}/versions",
                        json={"payload": draft_v1},
                        headers={
                            "Authorization": f"Bearer {platform_api_key}",
                            "Idempotency-Key": "typed-agent-template-version",
                        },
                    )
                    assert agent_version_response.status_code == 201, agent_version_response.text
                    assert agent_version_response.json()["payload"] == draft_v1
                    assert agent_version_response.json()["template_type"] == "agent"

                    agent_publish_response = await client.post(
                        f"/api/v1/platform/templates/{agent_template_id}/publish",
                        json={"version": 1},
                        headers={
                            "Authorization": f"Bearer {platform_api_key}",
                            "Idempotency-Key": "typed-agent-template-publish",
                        },
                    )
                    assert agent_publish_response.status_code == 200, agent_publish_response.text

                    unconfirmed_install = await client.post(
                        f"/api/v1/projects/{project_id}/agent/draft/template-installations",
                        json={"template_id": agent_template_id, "version": 1},
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "typed-agent-install-unconfirmed",
                        },
                    )
                    assert unconfirmed_install.status_code == 409, unconfirmed_install.text

                    confirmed_install = await client.post(
                        f"/api/v1/projects/{project_id}/agent/draft/template-installations",
                        json={
                            "template_id": agent_template_id,
                            "version": 1,
                            "confirm_replace": True,
                        },
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "typed-agent-install-confirmed",
                        },
                    )
                    assert confirmed_install.status_code == 201, confirmed_install.text
                    assert confirmed_install.json()["template_type"] == "agent"
                    assert confirmed_install.json()["copied_entity_ids"] == []

                    skill_template_response = await client.post(
                        "/api/v1/platform/templates",
                        json={"name": "Support skill", "template_type": "skill"},
                        headers={
                            "Authorization": f"Bearer {platform_api_key}",
                            "Idempotency-Key": "typed-skill-template-create",
                        },
                    )
                    assert skill_template_response.status_code == 201, skill_template_response.text
                    skill_template_id = skill_template_response.json()["id"]
                    skill_payload = {
                        "id": "support-policy-source",
                        "name": "Support policy",
                        "description": "Handle product questions",
                        "instructions": "Ask a clarifying question when needed.",
                    }
                    skill_version_response = await client.post(
                        f"/api/v1/platform/templates/{skill_template_id}/versions",
                        json={"payload": skill_payload},
                        headers={
                            "Authorization": f"Bearer {platform_api_key}",
                            "Idempotency-Key": "typed-skill-template-version",
                        },
                    )
                    assert skill_version_response.status_code == 201, skill_version_response.text
                    skill_publish_response = await client.post(
                        f"/api/v1/platform/templates/{skill_template_id}/publish",
                        json={"version": 1},
                        headers={
                            "Authorization": f"Bearer {platform_api_key}",
                            "Idempotency-Key": "typed-skill-template-publish",
                        },
                    )
                    assert skill_publish_response.status_code == 200, skill_publish_response.text

                    skill_install_response = await client.post(
                        f"/api/v1/projects/{project_id}/agent/draft/template-installations",
                        json={"template_id": skill_template_id, "version": 1},
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "typed-skill-install",
                        },
                    )
                    assert skill_install_response.status_code == 201, skill_install_response.text
                    copied_skill_id = skill_install_response.json()["copied_entity_ids"][0]
                    assert copied_skill_id != skill_payload["id"]
                    assert skill_install_response.json()["template_type"] == "skill"

                    filtered_templates = await client.get(
                        "/api/v1/templates",
                        params={"type": "skill"},
                        headers=tenant_headers,
                    )
                    assert filtered_templates.status_code == 200, filtered_templates.text
                    assert {item["id"] for item in filtered_templates.json()["items"]} == {
                        skill_template_id
                    }

                    installed_agent = await client.get(
                        f"/api/v1/projects/{project_id}/agent",
                        headers=tenant_headers,
                    )
                    assert installed_agent.status_code == 200, installed_agent.text
                    assert (
                        installed_agent.json()["draft_config"]["skills"][-1]["id"]
                        == copied_skill_id
                    )
                    draft_revision_before_v2 = installed_agent.json()["draft_revision"]

                    response = await client.get(
                        f"/api/v1/projects/{project_b_id}/agent",
                        headers=tenant_headers,
                    )
                    assert response.status_code == 200, response.text
                    assert response.json()["draft_config"] == draft_b_v1

                    config_v2 = deepcopy(draft_v1)
                    config_v2["scenario_graph"]["groups"][0]["name"] = "Greetings v2"
                    response = await client.post(
                        f"/api/v1/projects/{project_id}/agent/draft/validate",
                        json={"config": config_v2},
                        headers=tenant_headers,
                    )
                    assert response.status_code == 200, response.text
                    assert response.json()["valid"] is True

                    response = await client.patch(
                        f"/api/v1/projects/{project_id}/agent/draft",
                        json={"config": config_v2},
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "agent-draft-v2",
                            "If-Match": f'"{draft_revision_before_v2}"',
                        },
                    )
                    assert response.status_code == 200, response.text
                    assert response.json()["draft_config"] == config_v2

                    response = await client.post(
                        f"/api/v1/projects/{project_id}/agent/publish",
                        headers={**tenant_headers, "Idempotency-Key": "agent-publish-v2"},
                    )
                    assert response.status_code == 201, response.text
                    release_v2 = response.json()
                    assert release_v2["snapshot"]["scenario_graph"]["groups"][0]["name"] == (
                        "Greetings v2"
                    )

                    response = await client.get(
                        f"/api/v1/projects/{project_b_id}/agent",
                        headers=tenant_headers,
                    )
                    assert response.status_code == 200, response.text
                    assert response.json()["draft_config"] == draft_b_v1

                    response = await client.get(
                        f"/api/v1/projects/{project_id}/agent",
                        headers=tenant_headers,
                    )
                    assert response.status_code == 200, response.text
                    draft_after_release = response.json()["draft_config"]
                    draft_revision_after_release = response.json()["draft_revision"]
                    assert draft_after_release == config_v2

                    config_v3 = deepcopy(draft_after_release)
                    config_v3["scenario_graph"]["groups"][0]["name"] = "Greetings v3"
                    response = await client.patch(
                        f"/api/v1/projects/{project_id}/agent/draft",
                        json={"config": config_v3},
                        headers={
                            **tenant_headers,
                            "Idempotency-Key": "agent-draft-v3",
                            "If-Match": f'"{draft_revision_after_release}"',
                        },
                    )
                    assert response.status_code == 200, response.text
                    assert response.json()["draft_config"] == config_v3

                    response = await client.post(
                        f"/api/v1/projects/{project_id}/agent/publish",
                        headers={**tenant_headers, "Idempotency-Key": "agent-publish-v3"},
                    )
                    assert response.status_code == 201, response.text
                    release_v3 = response.json()
                    assert release_v3["version"] == release_v2["version"] + 1
                    assert release_v3["snapshot"]["scenario_graph"]["groups"][0]["name"] == (
                        "Greetings v3"
                    )

                    response = await client.get(
                        f"/api/v1/projects/{project_b_id}/agent",
                        headers=tenant_headers,
                    )
                    assert response.status_code == 200, response.text
                    assert response.json()["draft_config"] == draft_b_v1

                    response = await client.post(
                        f"/api/v1/projects/{project_id}/agent/rollback",
                        json={"release_id": release_v2["id"]},
                        headers={**tenant_headers, "Idempotency-Key": "agent-rollback-v2"},
                    )
                    assert response.status_code == 200, response.text
                    rollback_state = response.json()
                    assert rollback_state["active_release_id"] == release_v2["id"]
                    assert rollback_state["draft_config"] == config_v3

                    response = await client.get(
                        f"/api/v1/projects/{project_id}/agent",
                        headers=tenant_headers,
                    )
                    assert response.status_code == 200, response.text
                    state_after_rollback = response.json()
                    assert state_after_rollback["active_release_id"] == release_v2["id"]
                    assert state_after_rollback["draft_config"] == config_v3

                    response = await client.get(
                        f"/api/v1/projects/{project_b_id}/agent",
                        headers=tenant_headers,
                    )
                    assert response.status_code == 200, response.text
                    assert response.json()["draft_config"] == draft_b_v1

                    installation_rows = await api_connection.execute(
                        text(
                            "SELECT project_id, agent_id, installation_id, "
                            "source_template_id, source_version, "
                            "copied_scenario_ids FROM scenario_template_installations "
                            "WHERE (project_id = :project_id AND agent_id = :agent_id) "
                            "OR (project_id = :project_b_id AND agent_id = :agent_b_id) "
                            "ORDER BY project_id, installation_id"
                        ),
                        {
                            "project_id": project_id,
                            "agent_id": agent_id,
                            "project_b_id": project_b_id,
                            "agent_b_id": agent_b_id,
                        },
                    )
                    persisted_installations = [dict(row) for row in installation_rows.mappings()]
                    expected_installations = []
                    for installation in (installation_a, installation_b):
                        expected_installations.append(
                            {
                                "project_id": installation["project_id"],
                                "agent_id": installation["agent_id"],
                                "installation_id": installation["installation_id"],
                                "source_template_id": installation["source_template_id"],
                                "source_version": installation["source_version"],
                                "copied_scenario_ids": installation["copied_scenario_ids"],
                            }
                        )
                    for response in (confirmed_install, skill_install_response):
                        installation = response.json()
                        expected_installations.append(
                            {
                                "project_id": installation["project_id"],
                                "agent_id": installation["agent_id"],
                                "installation_id": installation["installation_id"],
                                "source_template_id": installation["source_template_id"],
                                "source_version": installation["source_version"],
                                "copied_scenario_ids": installation["copied_scenario_ids"],
                            }
                        )
                    expected_installations.sort(
                        key=lambda installation: (
                            installation["project_id"],
                            installation["installation_id"],
                        )
                    )
                    assert persisted_installations == expected_installations

                    response = await client.get(
                        f"/api/v1/templates/{template_id}",
                        headers=tenant_headers,
                    )
                    assert response.status_code == 200, response.text
                    source_v1 = next(
                        version
                        for version in response.json()["versions"]
                        if version["version"] == 1
                    )
                    assert source_v1["scenario_graph"] == stored_graph_v1
            finally:
                app.dependency_overrides.clear()
                await api_transaction.rollback()
                await api_connection.close()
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
                            await connection.execute(
                                text(f'DROP SCHEMA "{schema}" CASCADE')
                            )
                    finally:
                        await cleanup_engine.dispose()
            finally:
                await engine.dispose()

    asyncio.run(verify())
