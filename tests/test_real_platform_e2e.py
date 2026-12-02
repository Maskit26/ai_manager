from __future__ import annotations

import asyncio
import json
import os
from copy import deepcopy
from decimal import Decimal
from uuid import NAMESPACE_URL, uuid4, uuid5

import httpx
import pytest
from pydantic import SecretStr
from sqlalchemy import text
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import create_async_engine

from ai_seller_core.api.v1.schemas import AGENT_CONFIG_JSON_V1_EXAMPLE
from ai_seller_core.core.config import Settings
from ai_seller_core.dialog.runtime import InboundMessage
from ai_seller_core.dialog.scenario_runtime import ScenarioRuntime

_ACCOUNT_EXTERNAL_ID = "ai-manager-acceptance-e2e"
_OWNER_EXTERNAL_ID = "ai-manager-acceptance-e2e-owner"
_TARIFF_CODE = "ai_manager_acceptance_e2e"
_TARIFF_VERSION = 1
_DANCOIN_GRANT = Decimal("1000000.00")


def _secret_value(value: str | SecretStr) -> str:
    return value.get_secret_value() if isinstance(value, SecretStr) else value


def _idempotency_headers(
    token: str,
    key: str,
) -> dict[str, str]:
    return {
        "Authorization": f"Bearer {token}",
        "Idempotency-Key": key,
    }


async def _provision_test_billing(
    settings: Settings,
    account_id: str,
) -> tuple[str, str]:
    tariff_id = str(uuid5(NAMESPACE_URL, f"{_TARIFF_CODE}:{_TARIFF_VERSION}"))
    subscription_id = str(
        uuid5(NAMESPACE_URL, f"{_TARIFF_CODE}:subscription:{account_id}")
    )
    features = {
        "llm_calls_enabled": True,
        "catalog_import_enabled": False,
        "knowledge_base_enabled": False,
        "multi_channel_enabled": False,
    }
    limits: dict[str, int] = {}
    snapshot = {
        "features": features,
        "limits": limits,
        "included_agents": 1,
        "max_agents": 1,
    }
    engine = create_async_engine(_secret_value(settings.database_url))
    try:
        async with engine.begin() as connection:
            account_exists = await connection.scalar(
                text("SELECT 1 FROM public.accounts WHERE id = :account_id"),
                {"account_id": account_id},
            )
            assert account_exists == 1, "Onboarded account is missing from Server DB"

            result = await connection.execute(
                text(
                    """
                    INSERT INTO public.tariff_plans (
                        id,
                        code,
                        version,
                        name,
                        is_active,
                        included_agents,
                        max_agents,
                        extra_agent_daily_dancoin,
                        features,
                        limits,
                        dancoin_grant_conditions,
                        billing_options,
                        created_at
                    )
                    VALUES (
                        :id,
                        :code,
                        :version,
                        :name,
                        TRUE,
                        1,
                        1,
                        0,
                        CAST(:features AS JSONB),
                        CAST(:limits AS JSONB),
                        '{}'::JSONB,
                        '{}'::JSONB,
                        now()
                    )
                    ON CONFLICT (code, version)
                    DO UPDATE SET
                        name = EXCLUDED.name,
                        is_active = EXCLUDED.is_active,
                        included_agents = EXCLUDED.included_agents,
                        max_agents = EXCLUDED.max_agents,
                        extra_agent_daily_dancoin =
                            EXCLUDED.extra_agent_daily_dancoin,
                        features = EXCLUDED.features,
                        limits = EXCLUDED.limits,
                        dancoin_grant_conditions =
                            EXCLUDED.dancoin_grant_conditions,
                        billing_options = EXCLUDED.billing_options
                    RETURNING id
                    """
                ),
                {
                    "id": tariff_id,
                    "code": _TARIFF_CODE,
                    "version": _TARIFF_VERSION,
                    "name": "AI Manager Acceptance E2E",
                    "features": json.dumps(features),
                    "limits": json.dumps(limits),
                },
            )
            tariff_id = str(result.scalar_one())

            current_subscription_id = await connection.scalar(
                text(
                    """
                    SELECT id
                    FROM public.subscriptions
                    WHERE account_id = :account_id
                      AND status IN (
                          'trial',
                          'active',
                          'grace_period',
                          'parking'
                      )
                    ORDER BY created_at DESC
                    LIMIT 1
                    FOR UPDATE
                    """
                ),
                {"account_id": account_id},
            )
            subscription_values = {
                "id": str(current_subscription_id or subscription_id),
                "account_id": account_id,
                "tariff_plan_id": tariff_id,
                "snapshot": json.dumps(snapshot),
            }
            if current_subscription_id:
                await connection.execute(
                    text(
                        """
                        UPDATE public.subscriptions
                        SET tariff_plan_id = :tariff_plan_id,
                            status = 'active',
                            trial_used = FALSE,
                            current_period_start = now(),
                            current_period_end = now() + interval '365 days',
                            grace_until = NULL,
                            canceled_at = NULL,
                            snapshot = CAST(:snapshot AS JSONB),
                            updated_at = now()
                        WHERE id = :id
                        """
                    ),
                    subscription_values,
                )
            else:
                await connection.execute(
                    text(
                        """
                        INSERT INTO public.subscriptions (
                            id,
                            account_id,
                            tariff_plan_id,
                            status,
                            trial_used,
                            current_period_start,
                            current_period_end,
                            snapshot,
                            created_at,
                            updated_at
                        )
                        VALUES (
                            :id,
                            :account_id,
                            :tariff_plan_id,
                            'active',
                            FALSE,
                            now(),
                            now() + interval '365 days',
                            CAST(:snapshot AS JSONB),
                            now(),
                            now()
                        )
                        """
                    ),
                    subscription_values,
                )

            await connection.execute(
                text(
                    """
                    INSERT INTO public.dancoin_balances (
                        account_id,
                        grant_balance,
                        purchased_balance,
                        reserved_grant,
                        reserved_purchased,
                        debt_balance,
                        updated_at
                    )
                    VALUES (:account_id, :grant_balance, 0, 0, 0, 0, now())
                    ON CONFLICT (account_id)
                    DO UPDATE SET
                        grant_balance = EXCLUDED.grant_balance,
                        purchased_balance = 0,
                        reserved_grant = 0,
                        reserved_purchased = 0,
                        debt_balance = 0,
                        updated_at = now()
                    """
                ),
                {
                    "account_id": account_id,
                    "grant_balance": _DANCOIN_GRANT,
                },
            )

            billing_state = (
                await connection.execute(
                    text(
                        """
                        SELECT
                            tariff_plans.id AS tariff_id,
                            tariff_plans.is_active,
                            subscriptions.id AS subscription_id,
                            subscriptions.status,
                            dancoin_balances.grant_balance
                        FROM public.subscriptions
                        JOIN public.tariff_plans
                          ON tariff_plans.id = subscriptions.tariff_plan_id
                        JOIN public.dancoin_balances
                          ON dancoin_balances.account_id =
                             subscriptions.account_id
                        WHERE subscriptions.account_id = :account_id
                          AND subscriptions.status = 'active'
                        """
                    ),
                    {"account_id": account_id},
                )
            ).mappings().one()
            assert str(billing_state["tariff_id"]) == tariff_id
            assert billing_state["is_active"] is True
            assert str(billing_state["subscription_id"]) == str(
                current_subscription_id or subscription_id
            )
            assert billing_state["status"] == "active"
            assert Decimal(billing_state["grant_balance"]) == _DANCOIN_GRANT

        return tariff_id, str(current_subscription_id or subscription_id)
    finally:
        await engine.dispose()


async def _run_live_acceptance(settings: Settings) -> None:
    server_credential = _secret_value(settings.auth_exchange_server_credential)
    base_url = f"http://{settings.api_host}:{settings.api_port}"

    async with httpx.AsyncClient(base_url=base_url, timeout=30.0) as client:
        health = await client.get("/health")
        assert health.status_code == 200, (
            f"Configured live API is not healthy: {health.status_code}"
        )

        onboarding_response = await client.post(
            "/api/v1/internal/onboarding/accounts",
            headers={
                "Authorization": f"Bearer {server_credential}",
                "Idempotency-Key": "ai-manager-acceptance-onboarding-v1",
            },
            json={
                "identity_provider": "bitrix",
                "external_account_id": _ACCOUNT_EXTERNAL_ID,
                "external_owner_id": _OWNER_EXTERNAL_ID,
            },
        )
        assert onboarding_response.is_success, (
            "Account onboarding failed: "
            f"{onboarding_response.status_code} {onboarding_response.text}"
        )
        account_id = onboarding_response.json()["account_id"]

        authorization_response = await client.post(
            "/api/v1/auth/authorization",
            headers={"Authorization": f"Bearer {server_credential}"},
            json={
                "identity_provider": "bitrix",
                "external_user_id": _OWNER_EXTERNAL_ID,
                "account_id": account_id,
            },
        )
        assert authorization_response.status_code == 200, (
            "Owner authorization failed: "
            f"{authorization_response.status_code} "
            f"{authorization_response.text}"
        )
        access_token = authorization_response.json()["access_token"]

        tariff_id, subscription_id = await _provision_test_billing(
            settings,
            account_id,
        )

        project_response = await client.post(
            "/api/v1/projects",
            headers=_idempotency_headers(
                access_token,
                "ai-manager-acceptance-project-v1",
            ),
            json={"locale": "ru-RU", "timezone": "Europe/Moscow"},
        )
        assert project_response.is_success, (
            f"Project creation failed: {project_response.status_code} "
            f"{project_response.text}"
        )
        project_id = project_response.json()["id"]

        agent_response = await client.post(
            f"/api/v1/projects/{project_id}/agent",
            headers=_idempotency_headers(
                access_token,
                "ai-manager-acceptance-agent-v1",
            ),
        )
        assert agent_response.status_code == 201, (
            f"Agent creation failed: {agent_response.status_code} "
            f"{agent_response.text}"
        )

        agent_url = f"/api/v1/projects/{project_id}/agent"
        baseline_config = deepcopy(AGENT_CONFIG_JSON_V1_EXAMPLE)
        baseline_config["response_settings"] = {
            **baseline_config.get("response_settings", {}),
            "unmatched_action": "handoff_to_operator",
        }
        baseline_save = await client.patch(
            f"{agent_url}/draft",
            headers=_idempotency_headers(
                access_token,
                f"baseline-{uuid4().hex}",
            ),
            json={"config": baseline_config},
        )
        assert baseline_save.status_code == 200, (
            f"Agent baseline configuration failed: {baseline_save.status_code} "
            f"{baseline_save.text}"
        )

        initial_state_response = await client.get(
            agent_url,
            headers={"Authorization": f"Bearer {access_token}"},
        )
        assert initial_state_response.status_code == 200, (
            f"Draft load failed: {initial_state_response.status_code} "
            f"{initial_state_response.text}"
        )
        initial_state = initial_state_response.json()
        config = deepcopy(initial_state["draft_config"])
        config["scenario_graph"] = {
            "schema_version": 1,
            "groups": [{"id": "acceptance", "name": "Acceptance"}],
            "scenarios": [
                {
                    "id": "hello",
                    "group_id": "acceptance",
                    "enabled": True,
                    "priority": 100,
                    "entry_node_id": "trigger",
                    "nodes": [
                        {
                            "id": "trigger",
                            "type": "trigger",
                            "event": "message.received",
                        },
                        {
                            "id": "condition",
                            "type": "condition",
                            "match_mode": "any",
                            "conditions": [
                                {
                                    "field": "event.text",
                                    "operator": "text_match",
                                    "match_type": "exact",
                                    "value": ["hello"],
                                }
                            ],
                        },
                        {
                            "id": "reply",
                            "type": "action",
                            "action": "send_message",
                            "text_variants": ["Acceptance test response"],
                        },
                        {"id": "end", "type": "end"},
                    ],
                    "edges": [
                        {"source": "trigger", "target": "condition"},
                        {
                            "source": "condition",
                            "target": "reply",
                            "branch": "true",
                        },
                        {
                            "source": "condition",
                            "target": "end",
                            "branch": "false",
                        },
                        {"source": "reply", "target": "end"},
                    ],
                }
            ],
        }

        invalid_config = deepcopy(config)
        invalid_config["scenario_graph"]["scenarios"][0][
            "entry_node_id"
        ] = "missing-node"
        validate_url = f"{agent_url}/draft/validate"
        invalid_validation = await client.post(
            validate_url,
            headers={"Authorization": f"Bearer {access_token}"},
            json={"config": invalid_config},
        )
        assert invalid_validation.status_code == 422, (
            "Invalid graph was not rejected: "
            f"{invalid_validation.status_code} {invalid_validation.text}"
        )
        invalid_body = invalid_validation.json()
        error_body = invalid_body.get("error", invalid_body)
        details = error_body.get("details", [])
        assert details and any(
            "scenario_graph" in str(detail.get("field", ""))
            for detail in details
            if isinstance(detail, dict)
        ), f"Validation error is not bound to the graph field: {invalid_body}"

        state_after_invalid_validation = await client.get(
            agent_url,
            headers={"Authorization": f"Bearer {access_token}"},
        )
        assert (
            state_after_invalid_validation.json()["draft_config"]
            == initial_state["draft_config"]
        ), "Validation unexpectedly changed the saved draft"

        valid_validation = await client.post(
            validate_url,
            headers={"Authorization": f"Bearer {access_token}"},
            json={"config": config},
        )
        assert valid_validation.status_code == 200, (
            "Valid graph was rejected: "
            f"{valid_validation.status_code} {valid_validation.text}"
        )
        assert valid_validation.json() == {"valid": True}

        layout = {
            "schema_version": 1,
            "nodes": {},
            "viewport": {"x": 0, "y": 0, "zoom": 1},
        }
        save_response = await client.patch(
            f"{agent_url}/draft",
            headers=_idempotency_headers(access_token, f"save-{uuid4().hex}"),
            json={"config": config, "layout": layout},
        )
        assert save_response.status_code == 200, (
            f"Draft save failed: {save_response.status_code} "
            f"{save_response.text}"
        )

        saved_state = await client.get(
            agent_url,
            headers={"Authorization": f"Bearer {access_token}"},
        )
        assert saved_state.status_code == 200
        assert saved_state.json()["draft_config"] == config
        assert saved_state.json()["draft_layout"] == layout

        publish_response = await client.post(
            f"{agent_url}/publish",
            headers=_idempotency_headers(
                access_token,
                f"publish-{uuid4().hex}",
            ),
        )
        assert publish_response.status_code == 201, (
            f"Publish failed: {publish_response.status_code} "
            f"{publish_response.text}"
        )
        release = publish_response.json()
        assert release["snapshot"] == config
        assert "draft_layout" not in release["snapshot"]
        assert "layout" not in release["snapshot"]

        runtime = ScenarioRuntime(release["snapshot"])
        matched = await runtime.respond(
            InboundMessage(
                project_id=project_id,
                session_id=f"acceptance-{uuid4().hex}",
                text="hello",
                correlation_id=f"acceptance-{uuid4().hex}",
            )
        )
        assert matched.outbound_texts == ("Acceptance test response",)

        unmatched = await runtime.respond(
            InboundMessage(
                project_id=project_id,
                session_id=f"acceptance-{uuid4().hex}",
                text="no matching scenario",
                correlation_id=f"acceptance-{uuid4().hex}",
            )
        )
        assert unmatched.handoff_reason == "unmatched_scenario"

        print(
            "REAL_E2E_CREATED "
            f"account_id={account_id} "
            f"project_id={project_id} "
            f"agent_id={release['agent_id']} "
            f"tariff_id={tariff_id} "
            f"subscription_id={subscription_id} "
            f"release_id={release['id']} "
            f"dancoin_grant={_DANCOIN_GRANT}"
        )


def test_real_platform_agent_scenario_acceptance() -> None:
    if os.getenv("RUN_REAL_PLATFORM_E2E") != "1":
        pytest.skip(
            "Set RUN_REAL_PLATFORM_E2E=1 to write acceptance data "
            "to the real Server DB."
        )

    settings = Settings()
    if make_url(_secret_value(settings.database_url)).database != "ai_seller":
        pytest.fail("Real platform E2E is restricted to the ai_seller database")

    asyncio.run(_run_live_acceptance(settings))
