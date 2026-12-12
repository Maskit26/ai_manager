from __future__ import annotations

import asyncio
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from pydantic import ValidationError
from sqlalchemy import insert, text
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine

from ai_seller_core.api.auth import get_current_principal
from ai_seller_core.api.error_handlers import register_exception_handlers
from ai_seller_core.api.v1.router import router as v1_router
from ai_seller_core.core.config import Settings
from ai_seller_core.persistence.access_policy import AccountRole, Principal
from ai_seller_core.persistence.base import get_session
from ai_seller_core.persistence.models import (
    Account,
    AccountMembership,
    Agent,
    AgentRelease,
    Channel,
    ChatMessage,
    DialogSession,
    Project,
    User,
)

ROOT = Path(__file__).resolve().parents[1]


def _upgrade_head(sync_connection, schema: str) -> None:
    config = Config(str(ROOT / "alembic.ini"))
    config.set_main_option("script_location", str(ROOT / "migrations"))
    dialect = sync_connection.dialect
    original_default_schema = dialect.default_schema_name
    dialect.default_schema_name = schema
    try:
        config.attributes["connection"] = sync_connection.execution_options(
            schema_translate_map={None: schema}
        )
        command.upgrade(config, "head")
    finally:
        dialect.default_schema_name = original_default_schema


def test_read_position_advances_from_history_requests() -> None:
    try:
        database_url = Settings().database_url.get_secret_value()
    except ValidationError:
        pytest.skip("Configure DATABASE_URL for PostgreSQL dialog API tests")

    async def run() -> None:
        admin_engine = create_async_engine(database_url)
        schema = f"test_dialog_read_cursor_{uuid4().hex}"
        try:
            async with admin_engine.begin() as connection:
                await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
                await connection.execute(
                    text(
                        f'CREATE TABLE "{schema}".alembic_version '
                        "(version_num VARCHAR(32) NOT NULL, "
                        "CONSTRAINT alembic_version_pkc PRIMARY KEY (version_num))"
                    )
                )
            engine = create_async_engine(
                database_url,
                connect_args={"server_settings": {"search_path": f"{schema},public"}},
            )
            try:
                async with engine.begin() as connection:
                    await connection.run_sync(_upgrade_head, schema)
                factory = async_sessionmaker(engine, expire_on_commit=False)
                account_id, project_id = str(uuid4()), str(uuid4())
                user_id, channel_id = str(uuid4()), "max:cursor-test"
                agent_id, release_id, dialog_id = str(uuid4()), str(uuid4()), str(uuid4())
                older_id, newer_id = str(uuid4()), str(uuid4())
                async with factory() as session, session.begin():
                    await session.execute(insert(Account).values(id=account_id, status="active"))
                    await session.execute(insert(User).values(id=user_id))
                    await session.execute(
                        insert(Project).values(
                            id=project_id,
                            account_id=account_id,
                            locale="en",
                            timezone="UTC",
                            settings={},
                            status="active",
                        )
                    )
                    await session.execute(
                        insert(Channel).values(project_id=project_id, channel_id=channel_id)
                    )
                    agent = Agent(id=agent_id, project_id=project_id, status="draft")
                    session.add(agent)
                    await session.flush()
                    session.add(
                        AgentRelease(
                            id=release_id,
                            project_id=project_id,
                            agent_id=agent_id,
                            version=1,
                            snapshot={},
                        )
                    )
                    await session.flush()
                    agent.active_release_id = release_id
                    agent.status = "active"
                    session.add(
                        DialogSession(
                            id=dialog_id,
                            project_id=project_id,
                            channel_id=channel_id,
                            customer_id="customer-1",
                            external_chat_id="chat-1",
                            release_id=release_id,
                            state="active",
                        )
                    )
                    await session.flush()
                    session.add_all(
                        [
                            ChatMessage(
                                id=older_id,
                                project_id=project_id,
                                session_id=dialog_id,
                                channel_id=channel_id,
                                role="user",
                                content={"text": "older"},
                                created_at=datetime(2026, 1, 1, tzinfo=UTC),
                            ),
                            ChatMessage(
                                id=newer_id,
                                project_id=project_id,
                                session_id=dialog_id,
                                channel_id=channel_id,
                                role="assistant",
                                content={"text": "newer"},
                                created_at=datetime(2026, 1, 2, tzinfo=UTC),
                            ),
                        ]
                    )
                    session.add(
                        AccountMembership(
                            id=str(uuid4()),
                            account_id=account_id,
                            user_id=user_id,
                            role="admin",
                            status="active",
                        )
                    )
                principal = Principal(
                    user_id=user_id,
                    account_id=account_id,
                    role=AccountRole.ADMIN,
                    scopes=frozenset({"dialogs:read"}),
                )
                app = FastAPI()
                register_exception_handlers(app)
                app.include_router(v1_router)

                async def override_session():
                    async with factory() as session:
                        yield session

                app.dependency_overrides[get_session] = override_session
                app.dependency_overrides[get_current_principal] = lambda: principal
                async with AsyncClient(
                    transport=ASGITransport(app=app), base_url="http://test"
                ) as client:
                    path = f"/api/v1/dialogs/{dialog_id}/messages"
                    latest = await client.get(path, params={"limit": 1})
                    assert latest.status_code == 200
                    assert latest.json()["items"][-1]["id"] == newer_id
                    assert latest.json()["last_read_message_id"] == newer_id
                    older = await client.get(
                        path,
                        params={"limit": 1, "cursor": latest.json()["next_cursor"]},
                    )
                    assert older.status_code == 200
                    assert older.json()["items"][-1]["id"] == older_id
                    assert older.json()["last_read_message_id"] == newer_id
                    repeated = await client.get(path, params={"limit": 1})
                    assert repeated.status_code == 200
                    assert repeated.json()["last_read_message_id"] == newer_id

                    no_membership = Principal(
                        user_id=str(uuid4()),
                        account_id=account_id,
                        role=AccountRole.ADMIN,
                        scopes=frozenset({"dialogs:read"}),
                    )
                    app.dependency_overrides[get_current_principal] = lambda: no_membership
                    response = await client.get(path, params={"limit": 1})
                    assert response.status_code == 200
                    assert response.json()["items"]
                    assert response.json()["last_read_message_id"] is None
            finally:
                await engine.dispose()
        finally:
            async with admin_engine.begin() as connection:
                await connection.execute(text(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE'))
            await admin_engine.dispose()

    asyncio.run(run())
