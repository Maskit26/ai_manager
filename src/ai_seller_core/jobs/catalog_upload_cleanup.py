"""Independent upload maintenance; does not depend on Meilisearch availability."""

import asyncio
import logging
from datetime import UTC, datetime, timedelta
from pathlib import Path

from sqlalchemy import select

from ai_seller_core.core.config import get_settings
from ai_seller_core.core.logging import configure_logging
from ai_seller_core.persistence.base import database_lifespan, get_session_factory
from ai_seller_core.persistence.catalog_pipeline_models import CatalogUploadSession
from ai_seller_core.persistence.price_service import cleanup_catalog_uploads, prefix
from ai_seller_core.prices.upload_storage import LocalCatalogStorage


async def run_once():
    settings = get_settings()
    async with database_lifespan(settings):
        return await run_maintenance(get_session_factory(), settings)


async def run_maintenance(factory, settings):
    """Use the background process's existing DB lifespan; no extra process or timer."""
    storage = LocalCatalogStorage(Path(settings.catalog_upload_storage_root))
    from ai_seller_core.persistence.price_service import cleanup_uploads

    await cleanup_uploads(factory, settings, storage)
    from ai_seller_core.persistence.knowledge_service import cleanup_knowledge_orphans

    await cleanup_knowledge_orphans(factory, settings)
    count = await cleanup_catalog_uploads(factory, settings, storage)
    async with factory() as session, session.begin():
        uploads = (await session.scalars(select(CatalogUploadSession))).all()
        active = {prefix(upload) for upload in uploads}
    await storage.cleanup_orphans(
        active, datetime.now(UTC) - timedelta(seconds=settings.catalog_upload_ttl_seconds)
    )
    logging.getLogger(__name__).info("Catalog uploads expired", extra={"upload_imports": count})
    return count


def main():
    configure_logging("catalog-cleanup")
    asyncio.run(run_once())


if __name__ == "__main__":
    main()
