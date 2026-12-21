"""Verify Part 8 migration in an isolated schema on configured PostgreSQL."""

import asyncio
from uuid import uuid4

from alembic import command
from alembic.config import Config
from alembic.script import ScriptDirectory
from sqlalchemy import text
from sqlalchemy.ext.asyncio import create_async_engine

from ai_seller_core.core.config import get_settings


async def main():
    engine = create_async_engine(get_settings().database_url.get_secret_value())
    schema = "test_knowledge_contract_" + uuid4().hex
    async with engine.begin() as connection:
        await connection.execute(text(f'CREATE SCHEMA "{schema}"'))
        await connection.execute(text(f'SET LOCAL search_path TO "{schema}"'))

        def verify(sync):
            config = Config("alembic.ini")
            config.attributes["connection"] = sync
            command.upgrade(config, "20270108_search_lifecycle")
            command.upgrade(config, "head")
            command.upgrade(config, "head")
            assert (
                sync.scalar(text("SELECT version_num FROM alembic_version"))
                == ScriptDirectory.from_config(config).get_current_head()
            )
            columns = set(
                sync.execute(
                    text(
                        "SELECT column_name FROM information_schema.columns "
                        "WHERE table_schema=:schema AND table_name='kb_documents'"
                    ),
                    {"schema": schema},
                ).scalars()
            )
            assert {
                "format",
                "size_bytes",
                "checksum_sha256",
                "storage_key",
                "operation_id",
                "source_metadata",
            } <= columns
            checks = set(
                sync.execute(
                    text(
                        "SELECT conname FROM pg_constraint "
                        "WHERE connamespace=CAST(:schema AS regnamespace) AND contype='c'"
                    ),
                    {"schema": schema},
                ).scalars()
            )
            assert "ck_project_knowledge_settings_token_budget" in checks
            command.downgrade(config, "20270108_search_lifecycle")
            command.upgrade(config, "head")

        await connection.run_sync(verify)
        await connection.execute(text(f'DROP SCHEMA "{schema}" CASCADE'))
    await engine.dispose()
    print("Isolated schema: upgrade, repeat upgrade, downgrade, re-upgrade OK")


if __name__ == "__main__":
    asyncio.run(main())
