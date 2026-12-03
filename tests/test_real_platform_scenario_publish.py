from __future__ import annotations

import hashlib
import json
import os

import httpx
import pytest

from ai_seller_core.core.config import get_settings

DEFAULT_ACCOUNT_ID = "75a5451b-6107-4e04-a148-1bd75f573d74"
DEFAULT_PROJECT_ID = "f4ba902e-e8bb-4e48-8000-644a4ee44cb1"
OWNER_EXTERNAL_USER_ID = "ai-manager-acceptance-e2e-owner"


def _text_condition(match_type: str, *values: str) -> dict[str, object]:
    return {
        "field": "event.text",
        "operator": "text_match",
        "match_type": match_type,
        "value": list(values),
    }


def _condition(
    node_id: str,
    *,
    match_mode: str,
    conditions: list[dict[str, object]],
) -> dict[str, object]:
    return {
        "id": node_id,
        "type": "condition",
        "match_mode": match_mode,
        "conditions": conditions,
    }


def _reply(node_id: str, text: str) -> dict[str, object]:
    return {
        "id": node_id,
        "type": "action",
        "action": "send_message",
        "text_variants": [text],
    }


def _branch_edges(
    source: str,
    true_target: str,
    false_target: str,
) -> list[dict[str, str]]:
    return [
        {"source": source, "target": true_target, "branch": "true"},
        {"source": source, "target": false_target, "branch": "false"},
    ]


SCENARIO_GRAPH = {
    "schema_version": 1,
    "groups": [{"id": "routing-checks", "name": "Проверка маршрутов"}],
    "scenarios": [
        {
            "id": "customer-question-routing",
            "group_id": "routing-checks",
            "enabled": True,
            "priority": 100,
            "entry_node_id": "trigger",
            "nodes": [
                {
                    "id": "trigger",
                    "type": "trigger",
                    "event": "message.received",
                },
                _condition(
                    "exact-greeting",
                    match_mode="all",
                    conditions=[_text_condition("exact", "привет")],
                ),
                _condition(
                    "partial-price",
                    match_mode="all",
                    conditions=[_text_condition("partial", "цен")],
                ),
                _condition(
                    "all-delivery-terms",
                    match_mode="all",
                    conditions=[
                        _text_condition("partial", "доставк"),
                        _text_condition("partial", "срок", "когда"),
                    ],
                ),
                _condition(
                    "any-payment",
                    match_mode="any",
                    conditions=[
                        _text_condition("partial", "оплат"),
                        _text_condition("partial", "рассроч"),
                    ],
                ),
                _reply("reply-greeting", "Здравствуйте! Чем могу помочь?"),
                _reply("reply-price", "Расскажите, пожалуйста, какой товар вас интересует."),
                _reply(
                    "reply-delivery",
                    "Сроки доставки зависят от вашего адреса.",
                ),
                _reply(
                    "reply-payment",
                    "Можно оплатить заказ или оформить его в рассрочку.",
                ),
                _reply(
                    "reply-fallback",
                    "Не нашёл подходящий маршрут. Уточните, пожалуйста, вопрос.",
                ),
                {"id": "end", "type": "end"},
            ],
            "edges": [
                {"source": "trigger", "target": "exact-greeting"},
                *_branch_edges(
                    "exact-greeting",
                    "reply-greeting",
                    "partial-price",
                ),
                *_branch_edges(
                    "partial-price",
                    "reply-price",
                    "all-delivery-terms",
                ),
                *_branch_edges(
                    "all-delivery-terms",
                    "reply-delivery",
                    "any-payment",
                ),
                *_branch_edges(
                    "any-payment",
                    "reply-payment",
                    "reply-fallback",
                ),
                {"source": "reply-greeting", "target": "end"},
                {"source": "reply-price", "target": "end"},
                {"source": "reply-delivery", "target": "end"},
                {"source": "reply-payment", "target": "end"},
                {"source": "reply-fallback", "target": "end"},
            ],
        }
    ],
}


def _check_response(response: httpx.Response, operation: str) -> dict[str, object]:
    if not response.is_success:
        try:
            body = response.json()
        except ValueError:
            body = response.text[:1000]
        raise RuntimeError(
            f"{operation} failed with HTTP {response.status_code}: {body}"
        )
    if not response.content:
        return {}
    result = response.json()
    if not isinstance(result, dict):
        raise RuntimeError(f"{operation} returned an unexpected response")
    return result


def test_publish_routing_scenario_to_live_project() -> None:
    if os.environ.get("RUN_REAL_PLATFORM_SCENARIO_PUBLISH") != "1":
        pytest.skip(
            "Set RUN_REAL_PLATFORM_SCENARIO_PUBLISH=1 to update the live project."
        )

    settings = get_settings()
    credential = settings.auth_exchange_server_credential
    if credential is None:
        pytest.fail("AUTH_EXCHANGE_SERVER_CREDENTIAL is not configured")
    if settings.public_api_base_url is None:
        pytest.fail("PUBLIC_API_BASE_URL is not configured")

    base_url = str(settings.public_api_base_url).rstrip("/")
    graph_digest = hashlib.sha256(
        json.dumps(SCENARIO_GRAPH, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()[:20]
    headers = {"Content-Type": "application/json"}
    timeout = httpx.Timeout(30.0)

    with httpx.Client(base_url=base_url, timeout=timeout) as client:
        token_response = client.post(
            "/api/v1/auth/authorization",
            headers={
                **headers,
                "Authorization": f"Bearer {credential.get_secret_value()}",
            },
            json={
                "identity_provider": "bitrix",
                "external_user_id": OWNER_EXTERNAL_USER_ID,
                "account_id": DEFAULT_ACCOUNT_ID,
            },
        )
        token_grant = _check_response(token_response, "Owner token exchange")
        access_token = token_grant.get("access_token")
        if not isinstance(access_token, str) or not access_token:
            pytest.fail("Token exchange response did not contain access_token")

        auth_headers = {
            **headers,
            "Authorization": f"Bearer {access_token}",
        }
        project_path = f"/api/v1/projects/{DEFAULT_PROJECT_ID}"
        agent = _check_response(
            client.get(f"{project_path}/agent", headers=auth_headers),
            "Read current agent draft",
        )
        draft_config = agent.get("draft_config")
        if not isinstance(draft_config, dict):
            pytest.fail("The agent has no editable draft configuration")

        new_config = {**draft_config, "scenario_graph": SCENARIO_GRAPH}
        validation = _check_response(
            client.post(
                f"{project_path}/agent/draft/validate",
                headers=auth_headers,
                json={"config": new_config},
            ),
            "Validate scenario",
        )
        if validation.get("valid") is not True:
            pytest.fail("The API did not confirm scenario validation")

        draft_update: dict[str, object] = {"config": new_config}
        draft_layout = agent.get("draft_layout")
        if draft_layout is not None:
            draft_update["layout"] = draft_layout

        saved_agent = _check_response(
            client.patch(
                f"{project_path}/agent/draft",
                headers={
                    **auth_headers,
                    "Idempotency-Key": f"routing-draft-{graph_digest}",
                },
                json=draft_update,
            ),
            "Save scenario draft",
        )
        if saved_agent.get("draft_config") != new_config:
            pytest.fail("Saved draft does not match the requested configuration")

        release = _check_response(
            client.post(
                f"{project_path}/agent/publish",
                headers={
                    **auth_headers,
                    "Idempotency-Key": f"routing-release-{graph_digest}",
                },
            ),
            "Publish scenario release",
        )
        snapshot = release.get("snapshot")
        if (
            not isinstance(snapshot, dict)
            or snapshot.get("scenario_graph") != SCENARIO_GRAPH
        ):
            pytest.fail("Published release snapshot does not contain the new scenario")

    print(
        f"Published release {release.get('version')} "
        f"(id={release.get('id')}, project_id={DEFAULT_PROJECT_ID})"
    )
