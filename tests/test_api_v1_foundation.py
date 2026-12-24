import asyncio
import time
from contextlib import asynccontextmanager
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import httpx
import jwt
import pytest
from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import rsa
from pydantic import SecretStr

from ai_seller_core.api.v1 import agents as agents_api
from ai_seller_core.api.v1 import members as members_api
from ai_seller_core.api.v1 import onboarding as onboarding_api
from ai_seller_core.api.v1 import projects as projects_api
from ai_seller_core.api.v1 import scenario_templates as scenario_templates_api
from ai_seller_core.api.v1.schemas import (
    ProjectCreateRequest,
    ScenarioTemplateInstallRequest,
)
from ai_seller_core.core.config import Settings, get_settings
from ai_seller_core.persistence.access_policy import AccountRole, Principal
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.models import Account, Agent, AgentDraft, Project


class _ScalarResult:
    def __init__(self, rows: list[Project]) -> None:
        self._rows = rows

    def all(self) -> list[Project]:
        return self._rows


class _FakeSession:
    def __init__(self, account: Account, projects: list[Project]) -> None:
        self.account = account
        self.projects = projects
        self._in_transaction = False

    def in_transaction(self) -> bool:
        return self._in_transaction

    @asynccontextmanager
    async def begin(self):
        self._in_transaction = True
        try:
            yield
        finally:
            self._in_transaction = False

    async def get(self, model: type[Any], object_id: str) -> Account | None:
        if model is Account and str(self.account.id) == str(object_id):
            return self.account
        return None

    async def scalars(self, statement: Any) -> _ScalarResult:
        values = set(statement.compile().params.values())
        account_id = next(
            (project.account_id for project in self.projects if project.account_id in values),
            None,
        )
        matching_statuses = {
            project.status for project in self.projects if project.status in values
        }
        rows = [
            project
            for project in self.projects
            if project.account_id == account_id
            and (not matching_statuses or project.status in matching_statuses)
        ]
        return _ScalarResult(rows)

    async def scalar(self, statement: Any) -> Project | None:
        values = set(statement.compile().params.values())
        for project in self.projects:
            if project.id in values and project.account_id in values:
                return project
        return None


@pytest.fixture
def api_client(monkeypatch: pytest.MonkeyPatch):
    private_key = rsa.generate_private_key(public_exponent=65537, key_size=2048)
    public_key = (
        private_key.public_key()
        .public_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PublicFormat.SubjectPublicKeyInfo,
        )
        .decode()
    )
    settings = Settings(
        _env_file=None,
        database_url="postgresql+asyncpg://test:test@localhost/test",
        jwt_public_keys={"test-key": public_key},
        jwt_private_key=private_key.private_bytes(
            encoding=serialization.Encoding.PEM,
            format=serialization.PrivateFormat.PKCS8,
            encryption_algorithm=serialization.NoEncryption(),
        ).decode(),
        jwt_active_kid="test-key",
        auth_exchange_server_credential="test-auth-exchange-bootstrap-secret-32",
    )
    account = Account(id=str(uuid4()), status="active")
    other_account = Account(id=str(uuid4()), status="active")
    project = Project(
        id=str(uuid4()),
        account_id=account.id,
        locale="ru-RU",
        timezone="Europe/Moscow",
        settings={"private_configuration": "must-not-be-returned"},
        status="active",
    )
    inactive_project = Project(
        id=str(uuid4()),
        account_id=account.id,
        locale="ru-RU",
        timezone="Europe/Moscow",
        settings={},
        status="archived",
    )
    foreign_project = Project(
        id=str(uuid4()),
        account_id=other_account.id,
        locale="en-US",
        timezone="UTC",
        settings={},
        status="active",
    )
    session = _FakeSession(account, [project, inactive_project, foreign_project])
    principal = Principal(
        user_id=str(uuid4()),
        account_id=str(account.id),
        role=AccountRole.ADMIN,
        scopes=frozenset({"account:read", "projects:read"}),
    )
    monkeypatch.setattr(
        "ai_seller_core.api.auth.build_principal",
        lambda *_args, **_kwargs: _principal_result(principal),
    )

    async def override_session():
        yield session

    from ai_seller_core.main import create_app

    app = create_app()
    app.dependency_overrides[get_session] = override_session
    app.dependency_overrides[get_settings] = lambda: settings
    yield app, private_key, principal, project, foreign_project
    app.dependency_overrides.clear()


async def _principal_result(principal: Principal) -> Principal:
    return principal


def _token(private_key: Any, *, scopes: list[str] | None = None) -> str:
    now = int(time.time())
    return jwt.encode(
        {
            "iss": "ai-manager-api",
            "aud": "ai-manager-api",
            "sub": str(uuid4()),
            "account_id": str(uuid4()),
            "scopes": scopes or ["account:read", "projects:read"],
            "iat": now,
            "nbf": now,
            "exp": now + 60,
        },
        private_key,
        algorithm="RS256",
        headers={"kid": "test-key"},
    )


def _run(coro):
    return asyncio.run(coro)


def _valid_scenario_graph() -> dict[str, Any]:
    return {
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


def test_api_requires_authentication(api_client):
    app, _private_key, _principal, _project, _foreign_project = api_client

    async def request():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            unauthenticated = await client.get("/api/v1/account")
            invalid_token = await client.get(
                "/api/v1/account",
                headers={"Authorization": "Bearer not-a-valid-token"},
            )
            return unauthenticated, invalid_token

    response, invalid_token = _run(request())

    assert response.status_code == 401
    assert response.json()["error"]["code"] == "unauthorized"
    assert response.json()["error"]["request_id"]
    assert invalid_token.status_code == 401
    assert invalid_token.json()["error"]["code"] == "unauthorized"


def test_api_enforces_scope_and_role(api_client, monkeypatch):
    app, private_key, principal, _project, _foreign_project = api_client
    missing_scope_principal = Principal(
        user_id=principal.user_id,
        account_id=principal.account_id,
        role=AccountRole.ADMIN,
        scopes=frozenset({"account:read"}),
    )
    monkeypatch.setattr(
        "ai_seller_core.api.auth.build_principal",
        lambda *_args, **_kwargs: _principal_result(missing_scope_principal),
    )

    operator = Principal(
        user_id=str(uuid4()),
        account_id=principal.account_id,
        role=AccountRole.OPERATOR,
        scopes=frozenset({"projects:read"}),
    )

    async def requests():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            response_without_scope = await client.get(
                "/api/v1/projects",
                headers={"Authorization": f"Bearer {_token(private_key)}"},
            )
            monkeypatch.setattr(
                "ai_seller_core.api.auth.build_principal",
                lambda *_args, **_kwargs: _principal_result(operator),
            )
            response_without_role = await client.get(
                "/api/v1/projects",
                headers={"Authorization": f"Bearer {_token(private_key)}"},
            )
            return response_without_scope, response_without_role

    response_without_scope, response_without_role = _run(requests())
    assert response_without_scope.status_code == 403
    assert response_without_role.status_code == 403
    assert response_without_role.json()["error"]["code"] == "forbidden"


def test_api_hides_cross_tenant_projects_and_settings(api_client):
    app, private_key, _principal, project, foreign_project = api_client
    headers = {"Authorization": f"Bearer {_token(private_key)}"}

    async def requests():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            foreign_response = await client.get(
                f"/api/v1/projects/{foreign_project.id}",
                headers=headers,
            )
            own_response = await client.get(
                f"/api/v1/projects/{project.id}",
                headers=headers,
            )
            invalid_id_response = await client.get(
                "/api/v1/projects/not-a-uuid",
                headers=headers,
            )
            account_response = await client.get("/api/v1/account", headers=headers)
            list_response = await client.get("/api/v1/projects", headers=headers)
            active_list_response = await client.get(
                "/api/v1/projects?status=active",
                headers=headers,
            )
            return (
                foreign_response,
                own_response,
                invalid_id_response,
                account_response,
                list_response,
                active_list_response,
            )

    (
        foreign_response,
        own_response,
        invalid_id_response,
        account_response,
        list_response,
        active_list_response,
    ) = _run(requests())
    assert foreign_response.status_code == 404
    assert foreign_response.json()["error"]["code"] == "not_found"
    assert own_response.status_code == 200
    assert "private_configuration" not in own_response.text
    assert invalid_id_response.status_code == 422
    assert invalid_id_response.json()["error"]["code"] == "validation_error"
    assert "not-a-uuid" not in invalid_id_response.text
    assert account_response.status_code == 200
    assert list_response.status_code == 200
    assert len(list_response.json()["items"]) == 2
    assert active_list_response.status_code == 200
    assert len(active_list_response.json()["items"]) == 1


def test_api_openapi_lists_versioned_routes_and_error_examples(api_client):
    app, _private_key, _principal, _project, _foreign_project = api_client

    async def request():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            return await client.get("/openapi.json")

    response = _run(request())

    assert response.status_code == 200
    schema = response.json()
    http_methods = {"get", "post", "put", "patch", "delete"}
    for path, path_item in schema["paths"].items():
        for method in http_methods:
            operation = path_item.get(method)
            if operation is None:
                continue
            summary = operation.get("summary", "")
            assert summary.strip(), f"{method.upper()} {path} has no OpenAPI summary"
            assert any(
                "а" <= character.lower() <= "я" or character.lower() == "ё"
                for character in summary
            ), f"{method.upper()} {path} has no Russian OpenAPI summary"
            description = operation.get("description", "")
            assert description.strip(), f"{method.upper()} {path} has no OpenAPI description"
            assert any(
                "а" <= character.lower() <= "я" or character.lower() == "ё"
                for character in description
            ), f"{method.upper()} {path} has no Russian OpenAPI description"
    assert "/api/v1/account" in schema["paths"]
    assert "/api/v1/account/members" in schema["paths"]
    assert "/api/v1/account/members/{user_id}" in schema["paths"]
    assert "/api/v1/internal/onboarding/accounts" in schema["paths"]
    assert "/api/v1/projects" in schema["paths"]
    assert "/api/v1/projects/{project_id}/agent" in schema["paths"]
    assert "/api/v1/projects/{project_id}/agent/draft" in schema["paths"]
    assert "/api/v1/projects/{project_id}/agent/draft/validate" in schema["paths"]
    assert "/api/v1/projects/{project_id}/agent/publish" in schema["paths"]
    agent_path = "/api/v1/projects/{project_id}/agent"
    draft_path = f"{agent_path}/draft"
    validate_path = f"{draft_path}/validate"
    publish_path = f"{agent_path}/publish"
    assert schema["paths"][agent_path]["get"]["responses"]["200"]["content"]["application/json"][
        "schema"
    ]["$ref"].endswith("/AgentStateRead")
    assert schema["paths"][draft_path]["patch"]["requestBody"]["content"]["application/json"][
        "schema"
    ]["$ref"].endswith("/AgentDraftUpdateRequest")
    assert schema["paths"][draft_path]["patch"]["responses"]["200"]["content"]["application/json"][
        "schema"
    ]["$ref"].endswith("/AgentStateRead")
    assert schema["paths"][validate_path]["post"]["requestBody"]["content"]["application/json"][
        "schema"
    ]["$ref"].endswith("/AgentDraftValidateRequest")
    assert schema["paths"][validate_path]["post"]["responses"]["200"]["content"][
        "application/json"
    ]["schema"]["$ref"].endswith("/AgentDraftValidateResponse")
    assert schema["paths"][publish_path]["post"]["responses"]["201"]["content"]["application/json"][
        "schema"
    ]["$ref"].endswith("/AgentReleaseRead")
    dialog_write_paths = (
        "/api/v1/projects/{project_id}/dialogs",
        "/api/v1/dialogs/{dialog_id}/messages",
        "/api/v1/dialogs/{dialog_id}/notes",
    )
    for path in dialog_write_paths:
        operation = schema["paths"][path]["post"]
        assert operation["security"]
        assert any(
            parameter.get("in") == "header"
            and parameter.get("name", "").lower() == "idempotency-key"
            and parameter.get("required") is True
            for parameter in operation.get("parameters", [])
        )
    error_schema = schema["components"]["schemas"]["ErrorResponse"]
    assert error_schema["examples"][0]["error"]["code"] == "forbidden"
    assert error_schema["examples"][1]["error"]["code"] == "invalid_agent_config"
    error_body = schema["components"]["schemas"]["ErrorBody"]
    assert "details" in error_body["properties"]
    draft_config_example = schema["components"]["schemas"]["AgentDraftUpdateRequest"]["properties"][
        "config"
    ]["examples"][0]
    assert draft_config_example["scenario_graph"]["schema_version"] == 1
    assert draft_config_example["scenario_graph"]["groups"] == [
        {"id": "greetings", "name": "Greetings"}
    ]
    assert schema["components"]["schemas"]["AgentDraftValidateRequest"]["properties"]["config"][
        "examples"
    ][0]["scenario_graph"]["scenarios"]
    assert schema["components"]["schemas"]["AgentStateRead"]["properties"]["draft_layout"][
        "description"
    ]
    assert (
        schema["components"]["schemas"]["AgentReleaseRead"]["properties"]["snapshot"]["examples"][
            0
        ]["scenario_graph"]["schema_version"]
        == 1
    )
    project_responses = schema["paths"]["/api/v1/projects"]["get"]["responses"]
    assert {"400", "401", "402", "403", "404", "409", "413", "415", "422", "429", "500"} <= set(
        project_responses
    )
    template_write_operations = {
        "/api/v1/projects/{project_id}/scenario-templates": "post",
        "/api/v1/projects/{project_id}/scenario-templates/{template_id}": "patch",
        "/api/v1/projects/{project_id}/scenario-templates/{template_id}/versions": "post",
        "/api/v1/projects/{project_id}/scenario-templates/{template_id}/publish": "post",
        "/api/v1/projects/{project_id}/agent/draft/template-installations": "post",
        "/api/v1/platform/templates": "post",
        "/api/v1/platform/templates/{template_id}/versions": "post",
        "/api/v1/platform/templates/{template_id}/publish": "post",
    }
    assert "/api/v1/templates" in schema["paths"]
    assert "/api/v1/templates/{template_id}" in schema["paths"]
    assert "/api/v1/scenario-templates" not in schema["paths"]
    assert "/api/v1/scenario-templates/{template_id}" not in schema["paths"]
    assert "/api/v1/platform/scenario-templates" not in schema["paths"]
    assert "/api/v1/platform/scenario-templates/{template_id}/versions" not in schema["paths"]
    assert "/api/v1/platform/scenario-templates/{template_id}/publish" not in schema["paths"]
    assert (
        "/api/v1/projects/{project_id}/agent/draft/scenario-template-installations"
        not in schema["paths"]
    )
    assert "/api/v1/projects/{project_id}/scenario-templates/{template_id}" in schema["paths"]
    for path, method in template_write_operations.items():
        operation = schema["paths"][path][method]
        assert operation["security"]
        assert any(
            parameter.get("in") == "header"
            and parameter.get("name", "").lower() == "idempotency-key"
            and parameter.get("required") is True
            for parameter in operation.get("parameters", [])
        )


def test_platform_template_api_key_is_separate_and_required(api_client, monkeypatch):
    app, _private_key, _principal, _project, _foreign_project = api_client
    settings_provider = app.dependency_overrides[get_settings]
    original_settings = settings_provider()
    platform_key = "platform-admin-test-key-with-more-than-32-characters"
    configured_settings = original_settings.model_copy(
        update={"platform_admin_api_key": SecretStr(platform_key)}
    )
    captured_principal = {}

    async def execute_without_persistence(_session, *, action, **_kwargs):
        return await action(), False

    async def create_platform_template_stub(
        _session, *, principal, name, description, template_type
    ):
        captured_principal["value"] = principal
        now = datetime.now(UTC)
        return SimpleNamespace(
            id=str(uuid4()),
            template_type=template_type,
            scope="platform",
            project_id=None,
            name=name,
            description=description,
            created_at=now,
            updated_at=now,
        )

    monkeypatch.setattr(
        scenario_templates_api,
        "execute_idempotently",
        execute_without_persistence,
    )
    monkeypatch.setattr(
        scenario_templates_api,
        "create_platform_template",
        create_platform_template_stub,
    )

    async def request():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            no_configured_key = await client.post(
                "/api/v1/platform/templates",
                json={"name": "Common template"},
                headers={"Idempotency-Key": "key-unconfigured"},
            )
            app.dependency_overrides[get_settings] = lambda: configured_settings
            unauthenticated = await client.post(
                "/api/v1/platform/templates",
                json={"name": "Common template"},
                headers={"Idempotency-Key": "key-no-auth"},
            )
            invalid = await client.post(
                "/api/v1/platform/templates",
                json={"name": "Common template"},
                headers={
                    "Authorization": "Bearer invalid-platform-key",
                    "Idempotency-Key": "key-invalid",
                },
            )
            valid = await client.post(
                "/api/v1/platform/templates",
                json={"name": "Common template"},
                headers={
                    "Authorization": f"Bearer {platform_key}",
                    "Idempotency-Key": "key-valid",
                },
            )
            return no_configured_key, unauthenticated, invalid, valid

    no_configured_key, unauthenticated, invalid, valid = _run(request())

    assert no_configured_key.status_code == 503
    assert unauthenticated.status_code == 401
    assert invalid.status_code == 401
    assert valid.status_code == 201
    assert captured_principal["value"].scopes == frozenset({"platform:templates:write"})


def test_template_install_resolves_agent_for_project(monkeypatch):
    project_id = uuid4()
    agent_id = str(uuid4())
    template_id = uuid4()
    captured_agent_id = {}

    class InstallSession:
        @asynccontextmanager
        async def begin(self):
            yield

        async def scalar(self, _query):
            return agent_id

    async def execute_without_persistence(_session, *, action, **_kwargs):
        return await action(), False

    async def install_template_stub(
        _session, *, principal, project_id, agent_id, template_id, version, confirm_replace
    ):
        captured_agent_id["value"] = agent_id
        return SimpleNamespace(
            installation_id=str(uuid4()),
            project_id=project_id,
            agent_id=agent_id,
            source_template_id=template_id,
            source_version=version,
            template_type="scenario",
            copied_entity_ids=["copied-scenario"],
            copied_scenario_ids=["copied-scenario"],
            installed_at=datetime.now(UTC),
        )

    monkeypatch.setattr(
        scenario_templates_api,
        "execute_idempotently",
        execute_without_persistence,
    )
    monkeypatch.setattr(
        scenario_templates_api,
        "install_scenario_template",
        install_template_stub,
    )

    result = _run(
        scenario_templates_api.install_project_scenario_template(
            project_id=project_id,
            request=ScenarioTemplateInstallRequest(template_id=template_id, version=1),
            principal=SimpleNamespace(account_id=str(uuid4())),
            session=InstallSession(),
            idempotency_key="install-key",
        )
    )

    assert captured_agent_id["value"] == agent_id
    assert str(result.agent_id) == agent_id


def test_server_credential_authenticates_onboarding_and_provisioning_service(
    api_client,
    monkeypatch,
) -> None:
    app, _private_key, _principal, _project, _foreign_project = api_client
    account_id = str(uuid4())
    owner_user_id = str(uuid4())
    called: dict[str, Any] = {}

    async def provision(_session, **kwargs):
        called.update(kwargs)
        return SimpleNamespace(
            account_id=account_id,
            owner_user_id=owner_user_id,
            owner_membership_created=True,
        )

    async def execute_once(session, *, action, **_kwargs):
        assert session.in_transaction()
        return await action(), False

    monkeypatch.setattr(onboarding_api, "provision_account_with_owner", provision)
    monkeypatch.setattr(onboarding_api, "execute_idempotently", execute_once)

    async def requests():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            missing_credential = await client.post(
                "/api/v1/internal/onboarding/accounts",
                headers={"Idempotency-Key": "missing-credential"},
                json={
                    "external_account_id": "company-42",
                    "external_owner_id": "user-108",
                },
            )
            invalid_credential = await client.post(
                "/api/v1/internal/onboarding/accounts",
                headers={
                    "Authorization": "Bearer wrong",
                    "Idempotency-Key": "invalid-credential",
                },
                json={
                    "external_account_id": "company-42",
                    "external_owner_id": "user-108",
                },
            )
            accepted = await client.post(
                "/api/v1/internal/onboarding/accounts",
                headers={
                    "Authorization": "Bearer test-auth-exchange-bootstrap-secret-32",
                    "Idempotency-Key": "onboarding-1",
                },
                json={
                    "external_account_id": "company-42",
                    "external_owner_id": "user-108",
                },
            )
            return missing_credential, invalid_credential, accepted

    missing_credential, invalid_credential, accepted = _run(requests())

    assert missing_credential.status_code == 401
    assert invalid_credential.status_code == 401
    assert accepted.status_code == 200
    assert accepted.json() == {
        "account_id": account_id,
        "owner_user_id": owner_user_id,
        "owner_membership_created": True,
    }
    assert called == {
        "identity_provider": "bitrix",
        "external_account_id": "company-42",
        "external_owner_id": "user-108",
    }


def test_authorization_endpoint_requires_server_credential(api_client) -> None:
    app, _private_key, _principal, _project, _foreign_project = api_client

    async def request():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            return await client.post(
                "/api/v1/auth/authorization",
                json={"external_user_id": "user-108"},
            )

    response = _run(request())
    assert response.status_code == 401


def test_project_create_route_delegates_to_service_and_is_idempotent(
    api_client,
    monkeypatch,
) -> None:
    app, private_key, principal, _project, _foreign_project = api_client
    manager = Principal(
        user_id=principal.user_id,
        account_id=principal.account_id,
        role=AccountRole.ADMIN,
        scopes=frozenset({"projects:write"}),
    )
    created = Project(
        id=str(uuid4()),
        account_id=principal.account_id,
        locale="ru-RU",
        timezone="Europe/Moscow",
        settings={},
        status="active",
    )
    called: dict[str, Any] = {}

    async def create(_session, **kwargs):
        called.update(kwargs)
        return created

    async def execute_once(session, *, action, **_kwargs):
        assert session.in_transaction()
        return await action(), False

    monkeypatch.setattr(
        "ai_seller_core.api.auth.build_principal",
        lambda *_args, **_kwargs: _principal_result(manager),
    )
    monkeypatch.setattr(projects_api, "create_project_record", create)
    monkeypatch.setattr(projects_api, "execute_idempotently", execute_once)

    async def request():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            return await client.post(
                "/api/v1/projects",
                headers={
                    "Authorization": f"Bearer {_token(private_key)}",
                    "Idempotency-Key": "project-create-1",
                },
                json={"locale": "ru-RU", "timezone": "Europe/Moscow"},
            )

    response = _run(request())

    assert response.status_code == 201
    assert response.json() == {
        "id": created.id,
        "locale": "ru-RU",
        "timezone": "Europe/Moscow",
        "status": "active",
    }
    assert called == {
        "principal": manager,
        "locale": "ru-RU",
        "timezone": "Europe/Moscow",
    }


def test_project_currency_uses_iso_4217_contract() -> None:
    assert (
        ProjectCreateRequest(
            locale="ru-RU",
            timezone="Europe/Moscow",
            currency="RUB",
        ).currency
        == "RUB"
    )
    with pytest.raises(ValueError, match="pattern"):
        ProjectCreateRequest(
            locale="ru-RU",
            timezone="Europe/Moscow",
            currency="rub",
        )


def test_account_members_route_uses_membership_service(
    api_client,
    monkeypatch,
) -> None:
    app, private_key, principal, _project, _foreign_project = api_client
    reader = Principal(
        user_id=principal.user_id,
        account_id=principal.account_id,
        role=AccountRole.ADMIN,
        scopes=frozenset({"members:read"}),
    )
    members = [
        SimpleNamespace(
            user_id=str(uuid4()),
            role="operator",
            status="active",
        )
    ]
    called: dict[str, Any] = {}

    async def list_members(_session, **kwargs):
        called.update(kwargs)
        return members

    monkeypatch.setattr(
        "ai_seller_core.api.auth.build_principal",
        lambda *_args, **_kwargs: _principal_result(reader),
    )
    monkeypatch.setattr(members_api, "list_account_memberships", list_members)

    async def request():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            return await client.get(
                "/api/v1/account/members",
                headers={"Authorization": f"Bearer {_token(private_key)}"},
            )

    response = _run(request())

    assert response.status_code == 200
    assert response.json()["items"][0]["role"] == "operator"
    assert called == {
        "account_id": principal.account_id,
        "actor_user_id": principal.user_id,
    }


def test_agent_create_route_calls_service_and_returns_draft(
    api_client,
    monkeypatch,
) -> None:
    app, private_key, principal, project, _foreign_project = api_client
    writer = Principal(
        user_id=principal.user_id,
        account_id=principal.account_id,
        role=AccountRole.ADMIN,
        scopes=frozenset({"agents:write"}),
    )
    agent = Agent(id=str(uuid4()), project_id=project.id, status="draft")
    draft = AgentDraft(
        project_id=project.id,
        agent_id=agent.id,
        config={},
        layout={},
        revision=1,
    )
    called: dict[str, Any] = {}

    async def create(_session, **kwargs):
        called.update(kwargs)
        return agent

    async def get_state(_session, **_kwargs):
        return agent, draft

    async def execute_once(session, *, action, **_kwargs):
        assert session.in_transaction()
        return await action(), False

    monkeypatch.setattr(
        "ai_seller_core.api.auth.build_principal",
        lambda *_args, **_kwargs: _principal_result(writer),
    )
    monkeypatch.setattr(agents_api, "create_agent", create)
    monkeypatch.setattr(agents_api, "get_agent_state", get_state)
    monkeypatch.setattr(agents_api, "execute_idempotently", execute_once)

    async def request():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            return await client.post(
                f"/api/v1/projects/{project.id}/agent",
                headers={
                    "Authorization": f"Bearer {_token(private_key)}",
                    "Idempotency-Key": "agent-create-1",
                },
            )

    response = _run(request())

    assert response.status_code == 201
    assert response.json() == {
        "id": agent.id,
        "project_id": project.id,
        "status": "draft",
        "active_release_id": None,
        "draft_revision": 1,
        "draft_config": {},
        "draft_layout": {},
    }
    assert called == {
        "principal": writer,
        "project_id": project.id,
    }


def test_agent_editor_schema_is_backend_owned(
    api_client,
    monkeypatch,
) -> None:
    app, private_key, principal, project, _foreign_project = api_client
    reader = Principal(
        user_id=principal.user_id,
        account_id=principal.account_id,
        role=AccountRole.ADMIN,
        scopes=frozenset({"agents:read"}),
    )
    agent = SimpleNamespace(id=str(uuid4()), project_id=project.id)
    draft = SimpleNamespace(config={}, layout={})

    monkeypatch.setattr(
        "ai_seller_core.api.auth.build_principal",
        lambda *_args, **_kwargs: _principal_result(reader),
    )

    async def get_state(_session, **_kwargs):
        return agent, draft

    monkeypatch.setattr(agents_api, "get_agent_state", get_state)

    async def request():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            return await client.get(
                f"/api/v1/projects/{project.id}/agent/editor-schema",
                headers={"Authorization": f"Bearer {_token(private_key)}"},
            )

    response = _run(request())

    assert response.status_code == 200
    body = response.json()
    assert body["schema_version"] == 2
    rag_field = next(field for field in body["agent_fields"] if field["path"] == "rag.mode")
    assert rag_field["default"] == "auto"
    assert [option["value"] for option in rag_field["options"]] == ["auto", "always", "on_demand"]
    assert body["rag_json_schema"]["properties"]["mode"]["default"] == "auto"
    assert "rag_sources" in body["graph_json_schema"]["$defs"]["LlmNode"]["properties"]
    assert [
        field for field in body["agent_fields"] if field["path"] == "model_settings.model_id"
    ] == [
        {
            "path": "model_settings.model_id",
            "label": "LLM model",
            "control": "select",
            "options_source": "llm_model_catalog",
        }
    ]
    llm = next(item for item in body["nodes"] if item["type"] == "llm")
    assert llm["outputs"] == "outcomes"
    assert llm["fields"]["outcomes"]["control"] == "outcome-list"
    assert llm["fields"]["allowed_tools"]["options_source"] == "tool_catalog"
    assert isinstance(body["tool_catalog"], list)
    assert all(
        {"id", "name", "description", "arguments", "timeout_seconds", "max_result_bytes"}
        <= tool.keys()
        for tool in body["tool_catalog"]
    )
    assert "extraction_schema" in llm["json_schema"]["properties"]
    assert body["edge"]["branch"]["rules"]["llm"] == {
        "required": True,
        "values_from": {"field": "outcomes", "key": "id"},
    }
    assert body["nodes"][0]["fields"]["id"]["control"] == "text"
    assert body["graph_json_schema"]["properties"]["schema_version"] == {
        "enum": [1, 2],
        "title": "Schema Version",
        "type": "integer",
    }


def test_agent_draft_route_saves_layout_separately_and_preserves_when_omitted(
    api_client,
    monkeypatch,
) -> None:
    from ai_seller_core.persistence.agent_releases import AgentDraftRevisionConflictError

    app, private_key, principal, project, _foreign_project = api_client
    writer = Principal(
        user_id=principal.user_id,
        account_id=principal.account_id,
        role=AccountRole.ADMIN,
        scopes=frozenset({"agents:read", "agents:write"}),
    )
    agent = Agent(id=str(uuid4()), project_id=project.id, status="draft")
    original_layout = {
        "schema_version": 2,
        "scenarios": {
            "scenario-a": {
                "nodes": {"trigger-1": {"position": {"x": 20, "y": 40}}},
                "viewport": {"x": 0, "y": 0, "zoom": 1},
            },
            "scenario-b": {
                "nodes": {"trigger-1": {"position": {"x": 200, "y": 400}}},
                "viewport": {"x": 10, "y": 20, "zoom": 0.75},
            },
        },
    }
    config = {"prompt": "updated", "scenario_graph": _valid_scenario_graph()}
    response_config = config
    draft = AgentDraft(
        project_id=project.id,
        agent_id=agent.id,
        config={},
        layout=original_layout,
        revision=1,
    )
    save_calls: list[dict[str, Any]] = []
    request_data: list[dict[str, Any]] = []

    async def save(_session, **kwargs):
        if kwargs["expected_revision"] != draft.revision:
            raise AgentDraftRevisionConflictError(draft.revision)
        save_calls.append(kwargs)
        draft.config = kwargs["config"]
        if kwargs["layout"] is not None:
            draft.layout = kwargs["layout"]
        draft.revision += 1
        return draft

    async def get_state(_session, **_kwargs):
        return agent, draft

    async def execute_once(session, *, action, **kwargs):
        assert session.in_transaction()
        request_data.append(kwargs["request_data"])
        return await action(), False

    monkeypatch.setattr(
        "ai_seller_core.api.auth.build_principal",
        lambda *_args, **_kwargs: _principal_result(writer),
    )
    monkeypatch.setattr(agents_api, "save_agent_draft", save)
    monkeypatch.setattr(agents_api, "get_agent_state", get_state)
    monkeypatch.setattr(agents_api, "execute_idempotently", execute_once)

    async def request(body: dict[str, Any], key: str, if_match: str | None = '"1"'):
        headers = {
            "Authorization": f"Bearer {_token(private_key)}",
            "Idempotency-Key": key,
        }
        if if_match is not None:
            headers["If-Match"] = if_match
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            return await client.patch(
                f"/api/v1/projects/{project.id}/agent/draft",
                headers=headers,
                json=body,
            )

    preserved = _run(request({"config": config}, "layout-preserve"))
    assert preserved.status_code == 200
    assert preserved.headers["etag"] == '"2"'
    assert preserved.json()["draft_revision"] == 2
    assert preserved.json()["draft_layout"] == original_layout
    assert preserved.json()["draft_config"] == response_config
    assert save_calls[0]["layout"] is None
    assert save_calls[0]["config"] == config
    assert request_data[0]["layout"] is None

    cleared = _run(request({"config": config, "layout": {}}, "layout-clear", '"2"'))
    assert cleared.status_code == 200
    assert cleared.headers["etag"] == '"3"'
    assert cleared.json()["draft_revision"] == 3
    assert cleared.json()["draft_layout"] == {}
    assert cleared.json()["draft_config"] == response_config
    assert save_calls[1]["layout"] == {}
    assert save_calls[1]["config"] == config
    assert request_data[1]["layout"] == {}

    async def load():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            return await client.get(
                f"/api/v1/projects/{project.id}/agent",
                headers={"Authorization": f"Bearer {_token(private_key)}"},
            )

    loaded = _run(load())
    assert loaded.status_code == 200
    assert loaded.json()["draft_config"] == response_config
    assert loaded.json()["draft_revision"] == 3
    assert loaded.headers["etag"] == '"3"'

    missing_precondition = _run(request({"config": config}, "missing-if-match", None))
    assert missing_precondition.status_code == 428
    assert missing_precondition.json()["error"]["code"] == "PRECONDITION_REQUIRED"

    stale = _run(request({"config": config}, "stale-revision", '"1"'))
    assert stale.status_code == 409
    assert stale.json()["error"]["code"] == "DRAFT_REVISION_CONFLICT"
    assert stale.json()["error"]["details"][0]["current_revision"] == 3
    assert draft.revision == 3
    assert draft.config == config


def test_agent_release_route_returns_immutable_snapshot(api_client, monkeypatch) -> None:
    from datetime import UTC, datetime
    from types import SimpleNamespace

    app, private_key, principal, project, _foreign_project = api_client
    reader = Principal(
        user_id=principal.user_id,
        account_id=principal.account_id,
        role=AccountRole.ADMIN,
        scopes=frozenset({"agents:read"}),
    )
    release_id = str(uuid4())
    snapshot = {"prompt": "published snapshot"}
    release = SimpleNamespace(
        id=release_id,
        project_id=project.id,
        agent_id=str(uuid4()),
        version=2,
        snapshot=snapshot,
        created_at=datetime.now(UTC),
    )
    calls: list[dict[str, Any]] = []

    async def get_release(_session, **kwargs):
        calls.append(kwargs)
        return release

    monkeypatch.setattr(
        "ai_seller_core.api.auth.build_principal",
        lambda *_args, **_kwargs: _principal_result(reader),
    )
    monkeypatch.setattr(agents_api, "get_agent_release", get_release)

    async def request():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            return await client.get(
                f"/api/v1/projects/{project.id}/agent/releases/{release_id}",
                headers={"Authorization": f"Bearer {_token(private_key)}"},
            )

    response = _run(request())
    assert response.status_code == 200
    assert response.json()["snapshot"] == snapshot
    assert response.json()["version"] == 2
    assert calls == [
        {
            "principal": reader,
            "project_id": str(project.id),
            "release_id": release_id,
        }
    ]


def test_agent_draft_validate_route_checks_config_without_saving(
    api_client,
    monkeypatch,
) -> None:
    from ai_seller_core.persistence.agent_releases import _validate_config

    app, private_key, principal, project, _foreign_project = api_client
    writer = Principal(
        user_id=principal.user_id,
        account_id=principal.account_id,
        role=AccountRole.ADMIN,
        scopes=frozenset({"agents:write"}),
    )
    calls: list[dict[str, Any]] = []

    async def validate(session, **kwargs):
        assert session.in_transaction()
        _validate_config(kwargs["config"])
        calls.append(kwargs)

    monkeypatch.setattr(
        "ai_seller_core.api.auth.build_principal",
        lambda *_args, **_kwargs: _principal_result(writer),
    )
    monkeypatch.setattr(agents_api, "validate_agent_draft_config", validate)
    config = {"prompt": "Hello", "scenario_graph": _valid_scenario_graph()}

    async def request():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            return await client.post(
                f"/api/v1/projects/{project.id}/agent/draft/validate",
                headers={"Authorization": f"Bearer {_token(private_key)}"},
                json={"config": config},
            )

    response = _run(request())

    assert response.status_code == 200
    assert response.json() == {"valid": True, "warnings": []}
    assert calls == [
        {
            "principal": writer,
            "project_id": project.id,
            "config": config,
        }
    ]


def test_agent_draft_validate_route_returns_field_errors(
    api_client,
    monkeypatch,
) -> None:
    from ai_seller_core.persistence.agent_releases import _validate_config

    app, private_key, principal, project, _foreign_project = api_client
    writer = Principal(
        user_id=principal.user_id,
        account_id=principal.account_id,
        role=AccountRole.ADMIN,
        scopes=frozenset({"agents:write"}),
    )

    async def validate(_session, *, config, **_kwargs):
        _validate_config(config)

    monkeypatch.setattr(
        "ai_seller_core.api.auth.build_principal",
        lambda *_args, **_kwargs: _principal_result(writer),
    )
    monkeypatch.setattr(agents_api, "validate_agent_draft_config", validate)
    config = {"scenario_graph": _valid_scenario_graph()}
    config["scenario_graph"]["scenarios"][0]["nodes"][1]["text_variants"] = []

    async def request():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            return await client.post(
                f"/api/v1/projects/{project.id}/agent/draft/validate",
                headers={"Authorization": f"Bearer {_token(private_key)}"},
                json={"config": config},
            )

    response = _run(request())

    assert response.status_code == 422
    assert response.json()["error"]["code"] == "invalid_agent_config"
    assert response.json()["error"]["details"][0]["field"] == (
        "config.scenario_graph.scenarios[0].nodes[1].action.text_variants"
    )
    assert response.json()["error"]["details"][0]["reason"]


def test_validate_agent_draft_config_checks_project_access_and_entitlement(
    monkeypatch,
) -> None:
    from ai_seller_core.persistence import agent_releases
    from ai_seller_core.persistence.access_policy import ProjectPermission

    principal = Principal(
        user_id="user-1",
        account_id="account-1",
        role=AccountRole.ADMIN,
        scopes=frozenset({"agents:write"}),
    )
    calls: list[tuple[str, dict[str, Any]]] = []

    class ActiveTransaction:
        def in_transaction(self) -> bool:
            return True

    async def require_project_access(_session, _principal, project_id, *, permission):
        calls.append(
            (
                "project",
                {"project_id": project_id, "permission": permission},
            )
        )

    async def check_access(_session, **kwargs):
        calls.append(("entitlement", kwargs))

    monkeypatch.setattr(
        agent_releases,
        "require_project_access",
        require_project_access,
    )
    monkeypatch.setattr(agent_releases, "check_access", check_access)

    _run(
        agent_releases.validate_agent_draft_config(
            ActiveTransaction(),
            principal=principal,
            project_id="project-1",
            config={},
        )
    )

    assert calls == [
        (
            "project",
            {"project_id": "project-1", "permission": ProjectPermission.MANAGE},
        ),
        (
            "entitlement",
            {
                "account_id": "account-1",
                "action": "configuration",
                "project_id": "project-1",
            },
        ),
    ]


def test_json_request_body_limit(api_client):
    app, _private_key, _principal, _project, _foreign_project = api_client
    max_body_bytes = 2 * 1024 * 1024

    async def chunked_body():
        yield b'{"data":"'
        yield b"x" * max_body_bytes
        yield b'"}'

    async def request():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
        ) as client:
            oversized = await client.post(
                "/api/v1/account",
                headers={"Content-Type": "application/json"},
                content=b"x" * (max_body_bytes + 1),
            )
            chunked = await client.post(
                "/api/v1/account",
                headers={"Content-Type": "application/vnd.api+json"},
                content=chunked_body(),
            )
            accepted = await client.post(
                "/api/v1/account",
                headers={"Content-Type": "application/json"},
                json={"small": True},
            )
            multipart = await client.post(
                "/api/v1/account",
                headers={"Content-Type": "multipart/form-data; boundary=test"},
                content=b"x" * (max_body_bytes + 1),
            )
            return oversized, chunked, accepted, multipart

    oversized, chunked, accepted, multipart = _run(request())
    for response in (oversized, chunked):
        assert response.status_code == 413
        assert response.json()["error"]["code"] == "payload_too_large"
    assert accepted.status_code != 413
    assert multipart.status_code != 413
    assert "2 MiB" in app.openapi()["info"]["description"]
