"""Frozen migration, tenant constraints and erasure in a disposable server schema."""

import asyncio
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

import pytest
from alembic import command
from alembic.config import Config
from sqlalchemy import insert, text
from sqlalchemy.exc import DBAPIError, IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession, create_async_engine

from ai_seller_core.core.config import Settings
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogGeneration,
    CatalogImportStaging,
    CatalogIndexOperation,
    CatalogSettings,
    CatalogUploadPart,
    CatalogUploadSession,
)
from ai_seller_core.persistence.models import CatalogImport, CatalogImportError, LlmModel, Product
from ai_seller_core.persistence.project_deletion import _delete_project_rows

OLD_HEAD = "20270102_purge_domain_events"
NEW_HEAD = "20270103_catalog_step1"
TABLES = (
    "catalog_generations",
    "catalog_settings",
    "catalog_upload_sessions",
    "catalog_upload_parts",
    "catalog_import_staging",
    "catalog_index_operations",
)


def test_catalog_step1_server_migration_constraints_and_purge():
    async def verify():
        schema = "test_catalog_step1_" + uuid4().hex
        engine = create_async_engine(
            Settings().database_url.get_secret_value(),
            pool_size=1,
            max_overflow=0,
            connect_args={"server_settings": {"search_path": schema}},
        )
        root = Path(__file__).resolve().parents[1]
        config = Config(str(root / "alembic.ini"))
        config.set_main_option("script_location", str(root / "migrations"))

        def revision(connection, target, downgrade=False):
            config.attributes["connection"] = connection
            (command.downgrade if downgrade else command.upgrade)(config, target)

        try:
            async with engine.begin() as connection:
                await connection.exec_driver_sql(f'CREATE SCHEMA "{schema}"')
                await connection.run_sync(revision, OLD_HEAD)
                for sql in [
                    "INSERT INTO accounts (id,status) VALUES ('account','active')",
                    "INSERT INTO projects (id,account_id,locale,timezone,settings,status) "
                    "VALUES ('a','account','en','UTC','{}','active'),"
                    "('b','account','en','UTC','{}','active')",
                    "INSERT INTO catalog_sources "
                    "(id,project_id,kind,status,is_authoritative,mapping) VALUES "
                    "('source-a','a','csv','active',true,'{}'),"
                    "('source-b','b','csv','active',true,'{}')",
                    "INSERT INTO catalog_imports (id,project_id,source_id,status,total_rows,"
                    "processed_rows,error_count,source_read_complete,structural_error,"
                    "deactivation_safe) VALUES ('import-a','a','source-a','processing',"
                    "0,0,0,false,false,false),('import-b','b','source-b','processing',"
                    "0,0,0,false,false,false)",
                    "INSERT INTO products (id,project_id,source_id,external_id,sku,name,"
                    "attributes,price,stock,currency,status,version) VALUES "
                    "('legacy','a','source-a','001','00001','Legacy','{}',31.25,3,'RUB','active',1),"
                    "('other','b','source-b','001','00001','Other','{}',10,1,'RUB','active',1)",
                ]:
                    await connection.execute(text(sql))
                await connection.run_sync(revision, NEW_HEAD)
                # The historical migration is applied first; current ORM/purge
                # checks require all subsequent schema additions as well.
                await connection.run_sync(revision, "head")

            async with AsyncSession(engine, expire_on_commit=False) as session:

                async def rejected(statement):
                    try:
                        async with session.begin_nested():
                            await session.execute(statement)
                            await session.flush()
                    except IntegrityError:
                        return
                    raise AssertionError("Database accepted an invalid catalog row")

                async with session.begin():
                    legacy = await session.get(Product, "legacy")
                    assert legacy.price == Decimal("31.2500") and legacy.stock == Decimal("3")
                    assert legacy.sku == "00001" and legacy.images == []
                    assert legacy.price_confirmed_at is None and legacy.stock_confirmed_at is None
                    assert (await session.get(CatalogImport, "import-a")).mode == "snapshot"
                    session.add(
                        LlmModel(
                            model_id="catalog-test-model",
                            version=1,
                            name="Test",
                            is_active=True,
                            input_price_per_1k=Decimal("0"),
                            output_price_per_1k=Decimal("0"),
                            capabilities={"embeddings": True},
                            provider_metadata={},
                        )
                    )
                    await session.flush()
                    for project in ("a", "b"):
                        session.add(
                            CatalogGeneration(
                                id=f"gen-{project}",
                                project_id=project,
                                model_id="catalog-test-model",
                                model_version=1,
                                target_revision=1,
                            )
                        )
                    await session.flush()
                    session.add(CatalogSettings(project_id="a", source_id="source-a"))
                    await session.flush()
                    await rejected(
                        insert(CatalogSettings).values(
                            project_id="b",
                            active_generation_id="gen-a",
                        )
                    )
                    await rejected(
                        insert(CatalogSettings).values(
                            project_id="b",
                            source_id="source-a",
                        )
                    )
                    await rejected(
                        insert(CatalogGeneration).values(
                            project_id="a",
                            model_id="catalog-test-model",
                            model_version=99,
                            target_revision=1,
                        )
                    )
                    await rejected(
                        insert(CatalogGeneration).values(
                            project_id="a",
                            model_id="catalog-test-model",
                            model_version=1,
                            target_revision=1,
                            status="active",
                        )
                    )
                    generation = await session.get(CatalogGeneration, "gen-a")
                    # Keyword-only generations must work without any paid embedding model.
                    session.add(
                        CatalogGeneration(
                            id="gen-b-keyword",
                            project_id="b",
                            target_revision=1,
                            status="active",
                            total_products=1,
                            indexed_products=1,
                        )
                    )
                    await rejected(
                        insert(CatalogGeneration).values(
                            project_id="b",
                            target_revision=1,
                            model_id="catalog-test-model",
                            model_version=None,
                        )
                    )
                    generation.dimension = 2
                    generation.embedding_space = "space-test"
                    generation.status = "active"
                    await session.flush()
                    await rejected(
                        insert(CatalogGeneration).values(
                            project_id="a",
                            model_id="catalog-test-model",
                            model_version=1,
                            target_revision=1,
                            dimension=2,
                            embedding_space="space-test",
                            status="active",
                        )
                    )
                    session.add(
                        CatalogUploadSession(
                            id="upload-a",
                            project_id="a",
                            import_id="import-a",
                            file_key="file-1",
                            filename="price.csv",
                            format="csv",
                            content_type="text/csv",
                            expected_size=17 * 1024 * 1024,
                            sha256="a" * 64,
                            total_parts=3,
                            expires_at=datetime.now(UTC) + timedelta(hours=24),
                        )
                    )
                    await session.flush()
                    session.add(
                        CatalogUploadPart(
                            project_id="a",
                            upload_id="upload-a",
                            part_number=1,
                            size_bytes=8 * 1024 * 1024,
                            byte_offset=0,
                            sha256="a" * 64,
                            storage_key="part-1",
                        )
                    )
                    await session.flush()
                    await rejected(
                        insert(CatalogUploadPart).values(
                            project_id="a",
                            upload_id="upload-a",
                            part_number=1,
                            size_bytes=8,
                            byte_offset=0,
                            sha256="b" * 64,
                            storage_key="duplicate",
                        )
                    )
                    await rejected(
                        text(
                            "UPDATE catalog_upload_parts SET size_bytes=1 "
                            "WHERE upload_id='upload-a'"
                        )
                    )
                    await rejected(
                        insert(CatalogUploadPart).values(
                            project_id="b",
                            upload_id="upload-a",
                            part_number=1,
                            size_bytes=8,
                            byte_offset=0,
                            sha256="a" * 64,
                            storage_key="foreign",
                        )
                    )
                    await rejected(
                        insert(CatalogImportStaging).values(
                            project_id="a",
                            import_id="import-b",
                            upload_id="upload-a",
                            row_number=1,
                            source_row_number=2,
                        )
                    )
                    session.add(
                        CatalogImportStaging(
                            project_id="a",
                            import_id="import-a",
                            upload_id="upload-a",
                            row_number=1,
                            source_row_number=2,
                            normalized={"external_id": "001"},
                            present_fields=["external_id"],
                        )
                    )
                    session.add(
                        CatalogImportError(
                            project_id="a",
                            import_id="import-a",
                            upload_id="upload-a",
                            row_number=1,
                            source_row_number=2,
                            error_code="bad_price",
                            error_message="Invalid price",
                            category="completeness-critical",
                            details=[{"field": "price", "code": "not_decimal"}],
                        )
                    )
                    operation = {
                        "project_id": "a",
                        "generation_id": "gen-a",
                        "operation_key": "batch:1",
                        "kind": "upsert",
                        "source_revision": 1,
                        "index_name": "products",
                        "request_hash": "a" * 64,
                    }
                    await rejected(
                        insert(CatalogIndexOperation).values(
                            **operation,
                            status="enqueued",
                        )
                    )
                    session.add(CatalogIndexOperation(**operation))
                    await session.flush()
                    await rejected(insert(CatalogIndexOperation).values(**operation))
                    await rejected(
                        insert(CatalogIndexOperation).values(
                            **{**operation, "project_id": "b"},
                        )
                    )
                    session.add(
                        Product(
                            id="variant",
                            project_id="a",
                            source_id="source-a",
                            external_id="001-v",
                            name="Variant",
                            parent_product_id="legacy",
                            stock=Decimal("0.125"),
                            unit="kg",
                            min_order_quantity=Decimal("0.25"),
                            package_multiple=Decimal("0.125"),
                            old_price=Decimal("40.125"),
                            images=["https://example.com/image.jpg"],
                        )
                    )
                    await session.flush()
                    await rejected(
                        text("UPDATE products SET parent_product_id='other' WHERE id='variant'")
                    )
                    await rejected(
                        text("UPDATE products SET parent_product_id=id WHERE id='variant'")
                    )
                    await rejected(text("UPDATE products SET price=-1 WHERE id='legacy'"))
                    await rejected(text("UPDATE products SET stock='NaN' WHERE id='legacy'"))
                    await rejected(text("UPDATE products SET package_multiple=0 WHERE id='legacy'"))

                async with session.begin():
                    await _delete_project_rows(session, "a")
                    for table in TABLES:
                        count = await session.scalar(
                            text(f'SELECT count(*) FROM "{table}" WHERE project_id=:project'),
                            {"project": "a"},
                        )
                        assert count == 0, table
                    assert await session.get(Product, "other") is not None
                    await session.execute(
                        text("DELETE FROM catalog_generations WHERE project_id='b'")
                    )

            async with engine.begin() as connection:
                await connection.execute(
                    text(
                        "INSERT INTO catalog_import_errors "
                        "(id,project_id,import_id,row_number,error_code,"
                        "error_message,category,details) "
                        "VALUES ('downgrade-error','b','import-b',1,'invalid','Invalid field',"
                        "'non-critical','[{\"code\":\"invalid\"}]')"
                    )
                )
                with pytest.raises(DBAPIError, match="Detailed catalog errors"):
                    async with connection.begin_nested():
                        await connection.run_sync(revision, OLD_HEAD, True)
                await connection.execute(
                    text("DELETE FROM catalog_import_errors WHERE id='downgrade-error'")
                )
                await connection.run_sync(revision, OLD_HEAD, True)
                assert (
                    await connection.scalar(text("SELECT stock FROM products WHERE id='other'"))
                    == 1
                )
                await connection.run_sync(revision, NEW_HEAD)
                assert (
                    await connection.scalar(text("SELECT sku FROM products WHERE id='other'"))
                    == "00001"
                )
        finally:
            async with engine.begin() as connection:
                await connection.exec_driver_sql(f'DROP SCHEMA IF EXISTS "{schema}" CASCADE')
            await engine.dispose()

    asyncio.run(verify())
