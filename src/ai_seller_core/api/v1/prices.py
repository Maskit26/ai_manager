"""Price list settings, imports and the shared resumable upload API."""

import asyncio
import hashlib
import json
import re
import time
from pathlib import Path
from typing import Annotated
from uuid import UUID

from fastapi import APIRouter, Header, Query, Request, Response, Security
from fastapi.responses import StreamingResponse
from pydantic import ValidationError
from sqlalchemy import select, text
from sqlalchemy.ext.asyncio import async_sessionmaker

from ai_seller_core.api.auth import get_current_principal
from ai_seller_core.api.dependencies import DatabaseSession, IdempotencyKey, ProjectManager
from ai_seller_core.core.config import get_settings
from ai_seller_core.persistence import catalog_search
from ai_seller_core.persistence import catalog_validation as validation
from ai_seller_core.persistence import price_service as service
from ai_seller_core.persistence.access_policy import Principal, ProjectPermission, require_scopes
from ai_seller_core.persistence.authorization_service import require_project_access
from ai_seller_core.persistence.catalog_models import CatalogImport, CatalogImportError
from ai_seller_core.persistence.catalog_pipeline_models import (
    CatalogUploadPart,
    CatalogUploadSession,
)
from ai_seller_core.persistence.idempotency_service import execute_idempotently
from ai_seller_core.persistence.prices import request_catalog_finalization
from ai_seller_core.persistence.search_index import SearchIndexOperationError
from ai_seller_core.prices.report import FIELDS, csv_line, error_csv_row
from ai_seller_core.prices.responses import (
    CatalogSettingsRead,
    ImportErrorsRead,
    ImportListRead,
    ImportRead,
    LimitsRead,
    OperationRead,
    PartRead,
    PreviewRead,
    ProductKeywordSearchRead,
    ProductListRead,
    ProductRead,
    SourceRead,
    UploadRead,
)
from ai_seller_core.prices.schemas import (
    CatalogSettingsUpdate,
    EmptyCommand,
    ImportCreate,
    ImportStart,
    MappingUpdate,
    ProductFilters,
    ProductSearchRequest,
    SourceUpdate,
    UploadRequest,
)
from ai_seller_core.prices.upload_storage import LocalCatalogStorage, UploadStorageError

PriceReader = Annotated[Principal, Security(get_current_principal)]

router = APIRouter(prefix="/projects/{project_id}/catalog", tags=["prices"])

REVISION_RESPONSE = {
    "headers": {
        "ETag": {
            "description": 'Текущая ревизия ресурса в кавычках, например "1". Передать в If-Match.',
            "schema": {"type": "string"},
        }
    }
}


def config(request: Request):
    return getattr(request.app.state, "settings", None) or get_settings()


def storage(request: Request):
    return LocalCatalogStorage(Path(config(request).catalog_upload_storage_root))


def etag(response, data):
    response.headers["Cache-Control"] = "no-store"
    if "revision" in data:
        response.headers["ETag"] = f'"{data["revision"]}"'
    return data


@router.get(
    "/settings",
    response_model=CatalogSettingsRead,
    responses={200: REVISION_RESPONSE},
    summary="Получить настройки свежести каталога",
    description=(
        "Возвращает TTL цены и остатка, отдельную ревизию настроек, "
        "активное поколение и разрешённые атрибуты фильтрации. Платных вызовов нет."
    ),
)
async def read_catalog_settings(
    project_id: UUID,
    request: Request,
    response: Response,
    principal: PriceReader,
    session: DatabaseSession,
):
    async with session.begin():
        await service.authorize(session, principal, str(project_id))
        return etag(
            response, await service.catalog_settings_read(session, str(project_id), config(request))
        )


@router.patch(
    "/settings",
    response_model=CatalogSettingsRead,
    responses={200: REVISION_RESPONSE},
    summary="Изменить сроки свежести цены и остатка",
    description=(
        "Частично изменяет TTL: отсутствие поля сохраняет значение, null отключает срок. "
        "Требует If-Match настроек каталога и Idempotency-Key. "
        "Embedding-модель и поколения не меняются, векторы не пересчитываются."
    ),
)
async def patch_catalog_settings(
    project_id: UUID,
    body: CatalogSettingsUpdate,
    request: Request,
    response: Response,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
):
    expected = service.precondition(if_match)
    async with session.begin():
        data, _ = await mutate(
            session,
            principal,
            project_id,
            idempotency_key,
            "settings",
            body.model_dump(exclude_unset=True) | {"if_match": if_match},
            lambda: service.update_catalog_settings(
                session, str(project_id), body, expected, config(request)
            ),
        )
        return etag(response, data)


async def mutate(session, principal, project_id, key, operation, data, action):
    # Authorization always runs before replaying a cached response.
    project = await service.authorize(session, principal, str(project_id), write=True)
    result, replay = await execute_idempotently(
        session,
        scope=f"account:{project.account_id}",
        operation=operation_id(project_id, operation),
        key=key,
        request_data=data,
        action=action,
    )
    return result, replay


def operation_id(project_id, operation):
    # api_idempotency_records.operation is VARCHAR(80); paths contain multiple UUIDs.
    return "catalog:" + hashlib.sha256(f"{project_id}:{operation}".encode()).hexdigest()


def read_filters(request, *, category, currency, price_min, price_max, in_stock, attributes):
    allowed = {
        "category",
        "currency",
        "price_min",
        "price_max",
        "in_stock",
        "attributes",
        "limit",
        "cursor",
        "sku",
        "status",
        "parent_product_id",
        "q",
        "top_k",
    }
    allowed -= (
        {"sku", "status", "parent_product_id", "top_k"}
        if request.url.path.endswith("/search")
        else {"q", "top_k"}
    )
    if set(request.query_params) - allowed:
        raise service.CatalogUploadError(422, "unknown_search_parameter")
    try:
        values = json.loads(attributes) if attributes else {}
        return ProductFilters(
            category=category,
            currency=currency,
            price_min=price_min,
            price_max=price_max,
            in_stock=in_stock,
            attributes=values,
        )
    except (ValueError, ValidationError):
        raise service.CatalogUploadError(422, "invalid_product_filters") from None


@router.get(
    "/products",
    response_model=ProductListRead,
    summary="Получить список товаров каталога",
    description=(
        "Читает актуальный источник из PostgreSQL с точными фильтрами "
        "и проектным cursor. Платных вызовов нет."
    ),
)
async def products_list(
    project_id: UUID,
    request: Request,
    principal: PriceReader,
    session: DatabaseSession,
    limit: int = Query(default=20, ge=1, le=100),
    cursor: str | None = Query(default=None, max_length=1024),
    sku: str | None = Query(default=None, max_length=255),
    status: str = Query(default="active", pattern="^(active|inactive|all)$"),
    parent_product_id: UUID | None = None,
    category: str | None = Query(default=None, max_length=255),
    currency: str | None = None,
    price_min: str | None = None,
    price_max: str | None = None,
    in_stock: bool | None = None,
    attributes: str | None = Query(default=None, max_length=4096),
):
    filters = read_filters(
        request,
        category=category,
        currency=currency,
        price_min=price_min,
        price_max=price_max,
        in_stock=in_stock,
        attributes=attributes,
    )
    async with session.begin():
        await service.authorize(session, principal, str(project_id))
        return await catalog_search.list_products(
            session,
            str(project_id),
            filters,
            limit=limit,
            cursor=cursor,
            sku=sku,
            status=status,
            parent_product_id=str(parent_product_id) if parent_product_id else None,
            config=config(request),
        )


@router.get(
    "/products/{product_id}",
    response_model=ProductRead,
    summary="Получить карточку товара",
    description=(
        "Возвращает товар доступного проекта из PostgreSQL, варианты "
        "и свежесть коммерческих данных."
    ),
)
async def product_detail(
    project_id: UUID, product_id: UUID, principal: PriceReader, session: DatabaseSession
):
    async with session.begin():
        await service.authorize(session, principal, str(project_id))
        product = await catalog_search.get_product(session, str(project_id), str(product_id))
        if product is None:
            raise service.CatalogUploadError(404, "product_not_found")
        return product


@router.get(
    "/search",
    response_model=ProductKeywordSearchRead,
    summary="Найти товары по артикулу или тексту",
    description=(
        "Бесплатный поиск: сначала точный SKU в PostgreSQL, затем текстовый поиск "
        "Meilisearch. Кандидаты проверяются в БД."
    ),
)
async def keyword_search(
    project_id: UUID,
    request: Request,
    principal: PriceReader,
    session: DatabaseSession,
    q: str = Query(min_length=1, max_length=4000),
    limit: int = Query(default=20, ge=1, le=100),
    cursor: str | None = Query(default=None, max_length=1024),
    category: str | None = None,
    currency: str | None = None,
    price_min: str | None = None,
    price_max: str | None = None,
    in_stock: bool | None = None,
    attributes: str | None = Query(default=None, max_length=4096),
):
    if not q.strip():
        raise service.CatalogUploadError(422, "empty_search_query")
    filters = read_filters(
        request,
        category=category,
        currency=currency,
        price_min=price_min,
        price_max=price_max,
        in_stock=in_stock,
        attributes=attributes,
    )
    async with session.begin():
        await service.authorize(session, principal, str(project_id))
        await catalog_search.admit_keyword_search(session, str(project_id), principal.user_id)
    factory = async_sessionmaker(session.bind, expire_on_commit=False)
    try:
        return await catalog_search.search_products(
            factory,
            getattr(request.app.state, "search_index", None),
            str(project_id),
            q,
            filters,
            top_k=limit,
            cursor=cursor,
            paginate=True,
            config=config(request),
        )
    except SearchIndexOperationError:
        raise service.CatalogUploadError(503, "search_unavailable") from None


@router.post(
    "/search",
    response_model=OperationRead,
    status_code=202,
    summary="Запустить поиск товаров по смыслу",
    description=(
        "Создаёт идемпотентную semantic/hybrid операцию с проверкой лимита и прав "
        "на платный вызов. Результат — через GET /operations/{id}."
    ),
)
async def paid_search(
    project_id: UUID,
    body: ProductSearchRequest,
    request: Request,
    principal: PriceReader,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
):
    from ai_seller_core.jobs.catalog_search import request_search

    async with session.begin():
        await service.authorize(session, principal, str(project_id))
        return await request_search(
            session,
            principal,
            str(project_id),
            body,
            idempotency_key,
            config(request),
            getattr(request.app.state, "search_index", None),
        )


@router.get(
    "/limits",
    response_model=LimitsRead,
    summary="Получить лимиты загрузки прайсов",
    description="Возвращает действующие серверные квоты, размер частей и срок загрузки.",
)
async def limits(
    project_id: UUID, request: Request, principal: PriceReader, session: DatabaseSession
) -> dict:
    async with session.begin():
        await service.authorize(session, principal, str(project_id))
    cfg = config(request)
    return {
        "file_bytes": cfg.catalog_upload_file_bytes,
        "import_bytes": cfg.catalog_upload_import_bytes,
        "project_bytes": cfg.catalog_upload_project_bytes,
        "account_bytes": cfg.catalog_upload_account_bytes,
        "storage_reservation_factor": 3,
        "part_bytes": cfg.catalog_upload_part_bytes,
        "max_files": cfg.catalog_upload_max_files,
        "rows": cfg.catalog_upload_rows,
        "upload_ttl_seconds": cfg.catalog_upload_ttl_seconds,
        "xlsx_unpacked_bytes": cfg.catalog_upload_xlsx_unpacked_bytes,
        "import_starts_per_hour": cfg.catalog_import_starts_per_hour,
    }


@router.get(
    "/source",
    response_model=SourceRead,
    responses={200: REVISION_RESPONSE},
    summary="Получить настройки источника каталога",
    description="Возвращает выбранный источник, сопоставление колонок и его ревизию.",
)
async def read_source(
    project_id: UUID, response: Response, principal: PriceReader, session: DatabaseSession
) -> dict:
    async with session.begin():
        await service.authorize(session, principal, str(project_id))
        source, _, revision = await service.selected_source(session, str(project_id))
        return etag(response, service.source_read(source, revision))


@router.put(
    "/source",
    response_model=SourceRead,
    responses={200: REVISION_RESPONSE},
    summary="Настроить источник каталога",
    description="Сохраняет конфигурацию CSV/XLSX без переключения действующего каталога.",
)
async def write_source(
    project_id: UUID,
    body: SourceUpdate,
    response: Response,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
) -> dict:
    expected = service.precondition(if_match)
    async with session.begin():
        data, _ = await mutate(
            session,
            principal,
            project_id,
            idempotency_key,
            "source",
            body.model_dump(mode="json") | {"if_match": if_match},
            lambda: service.update_source(session, str(project_id), body, expected),
        )
        return etag(response, data)


@router.post(
    "/imports",
    response_model=ImportRead,
    responses={201: REVISION_RESPONSE},
    status_code=201,
    summary="Создать импорт прайса",
    description="Фиксирует режим и перечень файлов до загрузки. Разбор товаров не запускается.",
)
async def new_import(
    project_id: UUID,
    body: ImportCreate,
    request: Request,
    response: Response,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
) -> dict:
    async with session.begin():
        project = await service.authorize(session, principal, str(project_id), write=True)
        data, _ = await execute_idempotently(
            session,
            scope=f"account:{project.account_id}",
            operation=f"catalog:{project_id}:import.create",
            key=idempotency_key,
            request_data=body.model_dump(mode="json"),
            action=lambda: service.create_import(session, project, body, config(request)),
        )
        return etag(response, data)


@router.get(
    "/imports",
    response_model=ImportListRead,
    summary="Получить список импортов каталога",
    description="Возвращает импорты текущего проекта с ограничением размера страницы.",
)
async def imports(
    project_id: UUID,
    principal: PriceReader,
    session: DatabaseSession,
    limit: int = Query(default=20, ge=1, le=100),
    cursor: UUID | None = None,
) -> dict:
    async with session.begin():
        await service.authorize(session, principal, str(project_id))
        query = select(CatalogImport).where(CatalogImport.project_id == str(project_id))
        if cursor:
            query = query.where(CatalogImport.id > str(cursor))
        rows = (await session.scalars(query.order_by(CatalogImport.id).limit(limit + 1))).all()
        return {
            "items": [service.import_read(r) for r in rows[:limit]],
            "next_cursor": rows[limit - 1].id if len(rows) > limit else None,
        }


@router.get(
    "/imports/{import_id}",
    response_model=ImportRead,
    responses={200: REVISION_RESPONSE},
    summary="Получить состояние импорта каталога",
    description="Возвращает manifest, прогресс и ревизию импорта своего проекта.",
)
async def read_import(
    project_id: UUID,
    import_id: UUID,
    response: Response,
    principal: PriceReader,
    session: DatabaseSession,
) -> dict:
    response.headers["Cache-Control"] = "no-store"
    async with session.begin():
        await service.authorize(session, principal, str(project_id))
        record = await service.get_import(session, str(project_id), str(import_id))
        return etag(response, service.import_read(record))


@router.patch(
    "/imports/{import_id}/mapping",
    response_model=ImportRead,
    responses={200: REVISION_RESPONSE},
    summary="Настроить колонки импорта прайса",
    description="Сохраняет проверенное сопоставление колонок и сбрасывает устаревший preview.",
)
async def patch_mapping(
    project_id: UUID,
    import_id: UUID,
    body: MappingUpdate,
    response: Response,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
) -> dict:
    expected = service.precondition(if_match)

    async def action():
        record = await service.get_import(session, str(project_id), str(import_id), lock=True)
        service.match_revision(record, expected)
        if record.status not in service.EDITABLE | {"validated", "failed"}:
            raise service.CatalogUploadError(409, "import_not_editable")
        if record.status in {"validated", "failed"}:
            files = (
                await session.scalars(
                    select(CatalogUploadSession).where(
                        CatalogUploadSession.project_id == str(project_id),
                        CatalogUploadSession.import_id == record.id,
                    )
                )
            ).all()
            if not files or any(f.status != "ready" for f in files):
                raise service.CatalogUploadError(409, "files_not_ready")
            for file in files:
                service.require_live(file)
        _, _, revision = await service.selected_source(session, str(project_id))
        if body.source_revision != revision:
            raise service.CatalogUploadError(409, "source_revision_conflict")
        if any(
            f.file_key not in {i["file_key"] for i in record.manifest} for f in body.mapping.files
        ):
            raise service.CatalogUploadError(422, "unknown_mapping_file")
        record.mapping_snapshot = body.mapping.model_dump(mode="json") | {
            "source_revision": revision
        }
        await validation.reset_mapping_validation(session, record)
        record.statistics = {
            k: v for k, v in record.statistics.items() if not k.startswith("preview")
        }
        record.revision += 1
        return service.import_read(record)

    async with session.begin():
        data, _ = await mutate(
            session,
            principal,
            project_id,
            idempotency_key,
            f"{import_id}:mapping",
            body.model_dump(mode="json") | {"if_match": if_match},
            action,
        )
        return etag(response, data)


@router.post(
    "/imports/{import_id}/preview",
    response_model=OperationRead,
    status_code=202,
    summary="Подготовить предварительный просмотр прайса",
    description="Ставит ограниченный и обезличенный просмотр CSV/XLSX в фоновую очередь.",
)
async def preview_start(
    project_id: UUID,
    import_id: UUID,
    body: EmptyCommand,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
) -> dict:
    expected = service.precondition(if_match)

    async def action():
        record = await service.get_import(session, str(project_id), str(import_id), lock=True)
        service.match_revision(record, expected)
        service.require_editable(record)
        uploads = (
            await session.scalars(
                select(CatalogUploadSession).where(
                    CatalogUploadSession.project_id == str(project_id),
                    CatalogUploadSession.import_id == record.id,
                )
            )
        ).all()
        if len(uploads) != len(record.manifest) or any(u.status != "ready" for u in uploads):
            raise service.CatalogUploadError(409, "files_not_ready")
        for upload in uploads:
            service.require_live(upload)
        record.statistics = {**record.statistics, "preview_status": "pending", "stage": "preview"}
        record.revision += 1
        return await service.queue_command(session, record, "catalog_upload_preview")

    async with session.begin():
        data, _ = await mutate(
            session,
            principal,
            project_id,
            idempotency_key,
            f"{import_id}:preview",
            {"if_match": if_match},
            action,
        )
        return data


@router.get(
    "/imports/{import_id}/preview",
    response_model=PreviewRead,
    summary="Получить предварительный просмотр прайса",
    description="Возвращает до пяти безопасных строк на видимый лист без выполнения формул.",
)
async def preview_read(
    project_id: UUID, import_id: UUID, principal: PriceReader, session: DatabaseSession
) -> dict:
    async with session.begin():
        await service.authorize(session, principal, str(project_id))
        record = await service.get_import(session, str(project_id), str(import_id))
        info = record.statistics
        return {
            "ready": info.get("preview_status") == "ready",
            "status": info.get("preview_status", "not_requested"),
            "files": info.get("preview_files", []),
            "error_code": info.get("preview_error"),
        }


@router.post(
    "/imports/{import_id}/cancel",
    response_model=OperationRead,
    status_code=202,
    summary="Отменить загрузку прайса",
    description="Запрашивает фоновую очистку временных файлов и отмену неподтверждённого импорта.",
)
async def cancel(
    project_id: UUID,
    import_id: UUID,
    body: EmptyCommand,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
) -> dict:
    expected = service.precondition(if_match)

    async def action():
        record = await service.get_import(session, str(project_id), str(import_id), lock=True)
        service.match_revision(record, expected)
        if record.status not in service.EDITABLE | {"failed", "validated", "pending", "processing"}:
            raise service.CatalogUploadError(409, "import_not_cancellable")
        record.status = "cancel_requested"
        record.revision += 1
        return await service.queue_command(session, record, "catalog_upload_cancel")

    async with session.begin():
        data, _ = await mutate(
            session,
            principal,
            project_id,
            idempotency_key,
            f"{import_id}:cancel",
            {"if_match": if_match},
            action,
        )
        return data


@router.post(
    "/imports/{import_id}/start",
    response_model=OperationRead,
    status_code=202,
    summary="Запустить разбор и проверку прайса",
    description=(
        "Проверяет все файлы manifest и готовит staging с отчётом. "
        "Запись товаров выполняется отдельной финализацией."
    ),
)
async def start_import(
    project_id: UUID,
    import_id: UUID,
    body: ImportStart,
    request: Request,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
) -> dict:
    expected = service.precondition(if_match)
    async with session.begin():
        data, _ = await mutate(
            session,
            principal,
            project_id,
            idempotency_key,
            f"{import_id}:start",
            body.model_dump() | {"if_match": if_match},
            lambda: validation.start_validation(
                session, str(project_id), str(import_id), expected, body, config(request)
            ),
        )
        return data


@router.post(
    "/imports/{import_id}/finalize",
    response_model=OperationRead,
    status_code=202,
    summary="Применить проверенный прайс к каталогу",
    description=(
        "Атомарно применяет staging и сохраняет задание синхронизации поиска. "
        "Требует завершённой проверки и актуальной ревизии каталога."
    ),
)
async def finalize_import(
    project_id: UUID,
    import_id: UUID,
    body: EmptyCommand,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
) -> dict:
    expected = service.precondition(if_match)
    async with session.begin():
        data, _ = await mutate(
            session,
            principal,
            project_id,
            idempotency_key,
            f"{import_id}:finalize",
            body.model_dump() | {"if_match": if_match},
            lambda: request_catalog_finalization(
                session, str(project_id), str(import_id), expected
            ),
        )
        return data


@router.get(
    "/imports/{import_id}/errors",
    response_model=ImportErrorsRead,
    summary="Получить ошибки строк прайса",
    description=(
        "Возвращает безопасную диагностику с файлом, листом и номером строки. "
        "Курсор привязан к попытке проверки."
    ),
)
async def import_errors(
    project_id: UUID,
    import_id: UUID,
    principal: PriceReader,
    session: DatabaseSession,
    limit: int = Query(default=20, ge=1, le=100),
    cursor: str | None = Query(default=None, max_length=60),
) -> dict:
    async with session.begin():
        await service.authorize(session, principal, str(project_id))
        record = await service.get_import(session, str(project_id), str(import_id))
        run = record.statistics.get("validation_run")
        after = 0
        if cursor:
            match = re.fullmatch(r"([0-9a-f]{32}):([0-9]{1,10})", cursor)
            if not match:
                raise service.CatalogUploadError(422, "invalid_cursor")
            if match[1] != run:
                raise service.CatalogUploadError(409, "report_revision_conflict")
            after = int(match[2])
        rows = (
            await session.execute(
                validation.errors_query(str(project_id), str(import_id))
                .where(CatalogImportError.row_number > after)
                .order_by(CatalogImportError.row_number)
                .limit(limit + 1)
            )
        ).all()
        return {
            "items": [validation.error_read(e, u) for e, u in rows[:limit]],
            "next_cursor": f"{run}:{rows[limit - 1][0].row_number}" if len(rows) > limit else None,
            "validation_run": run,
            "complete": record.status not in {"pending", "processing"},
        }


@router.get(
    "/imports/{import_id}/errors/export",
    response_class=StreamingResponse,
    summary="Скачать отчёт об ошибках прайса",
    description=(
        "Потоковый CSV из согласованного снимка БД с защитой от формул. "
        "Доступен после окончания проверки."
    ),
    responses={200: {"content": {"text/csv": {"schema": {"type": "string", "format": "binary"}}}}},
)
async def export_errors(
    project_id: UUID,
    import_id: UUID,
    request: Request,
    principal: PriceReader,
    session: DatabaseSession,
):
    await session.begin()
    try:
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY"))
        timeout = str(config(request).catalog_report_timeout_seconds * 1000)
        for setting in ("statement_timeout", "idle_in_transaction_session_timeout"):
            await session.execute(
                text("SELECT set_config(:setting, :timeout, true)"),
                {"setting": setting, "timeout": timeout},
            )
        if (
            await session.scalar(text("SELECT current_setting('transaction_timeout', true)"))
            is not None
        ):
            await session.execute(
                text("SELECT set_config('transaction_timeout', :timeout, true)"),
                {"timeout": timeout},
            )
        await service.authorize(session, principal, str(project_id))
        record = await service.get_import(session, str(project_id), str(import_id))
        if record.status in {"draft", "uploading", "ready", "pending", "processing"}:
            raise service.CatalogUploadError(409, "report_not_ready")
    except BaseException:
        await session.rollback()
        raise

    async def stream():
        try:
            yield b"\xef\xbb\xbf" + csv_line(FIELDS)
            deadline = time.monotonic() + config(request).catalog_report_timeout_seconds
            result = await session.stream(
                validation.errors_query(str(project_id), str(import_id))
                .order_by(CatalogImportError.row_number)
                .execution_options(yield_per=500)
            )
            async for error, upload in result:
                if time.monotonic() > deadline:
                    raise TimeoutError("Catalog report download timed out")
                yield error_csv_row(validation.error_read(error, upload))
        finally:
            await session.rollback()

    return StreamingResponse(
        stream(),
        media_type="text/csv; charset=utf-8",
        headers={
            "Content-Disposition": f'attachment; filename="catalog-errors-{import_id}.csv"',
            "Cache-Control": "no-store",
        },
    )


upload_router = APIRouter(prefix="/projects/{project_id}/uploads", tags=["uploads"])


def upload_operation_id(project_id, operation):
    return "uploads:" + hashlib.sha256(f"{project_id}:{operation}".encode()).hexdigest()


async def mutate_upload(session, principal, project_id, key, operation, data, action):
    project = await service.authorize(session, principal, str(project_id), write=True)
    return await execute_idempotently(
        session,
        scope=f"account:{project.account_id}",
        operation=upload_operation_id(project_id, operation),
        key=key,
        request_data=data,
        action=action,
    )


@upload_router.post(
    "",
    response_model=UploadRead,
    status_code=201,
    responses={201: REVISION_RESPONSE},
    summary="Создать общую сессию загрузки файла",
    description="Принимает manifest файла любого типа или ссылку на файл импорта каталога. "
    "Возвращает upload_id, размер частей и срок докачки. If-Match: 0 для нового файла.",
)
async def new_upload(
    project_id: UUID,
    body: UploadRequest,
    request: Request,
    response: Response,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
):
    expected = service.precondition(if_match)
    async with session.begin():
        project = await service.authorize(session, principal, str(project_id), write=True)
        data, _ = await execute_idempotently(
            session,
            scope=f"account:{project.account_id}",
            operation=upload_operation_id(project_id, "upload:create"),
            key=idempotency_key,
            request_data=body.model_dump() | {"if_match": if_match},
            action=lambda: service.create_file_upload(
                session, project, body, config(request), expected
            ),
        )
        return etag(response, data)


@upload_router.get(
    "/{upload_id}",
    response_model=UploadRead,
    responses={200: REVISION_RESPONSE},
    summary="Получить состояние загрузки файла",
    description="Возвращает принятые и недостающие номера частей для продолжения загрузки.",
)
async def read_upload(
    project_id: UUID,
    upload_id: UUID,
    response: Response,
    principal: PriceReader,
    session: DatabaseSession,
) -> dict:
    async with session.begin():
        await service.authorize(session, principal, str(project_id))
        upload = await service.get_upload(session, str(project_id), str(upload_id))
        if upload.purpose != "catalog":
            require_scopes(principal, {"projects:read"})
            await require_project_access(
                session, principal, str(project_id), permission=ProjectPermission.READ
            )
        return etag(response, await service.upload_read(session, upload))


@upload_router.put(
    "/{upload_id}/parts/{part_number}",
    response_model=PartRead,
    responses={
        201: REVISION_RESPONSE,
        200: {
            "model": PartRead,
            "description": "Идентичная часть уже принята, повторная запись не выполняется.",
            **REVISION_RESPONSE,
        },
    },
    status_code=201,
    summary="Загрузить часть файла",
    description=(
        "Принимает бинарное тело с проверкой SHA-256 и точного размера "
        "без накопления файла в памяти."
    ),
    openapi_extra={
        "requestBody": {
            "required": True,
            "content": {
                "application/octet-stream": {"schema": {"type": "string", "format": "binary"}}
            },
        }
    },
)
async def put_part(
    project_id: UUID,
    upload_id: UUID,
    part_number: int,
    request: Request,
    response: Response,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    x_part_sha256: str = Header(alias="X-Part-SHA256"),
) -> dict:
    if request.headers.get("content-type", "").split(";")[0] != "application/octet-stream":
        raise service.CatalogUploadError(415, "binary_content_type_required")
    if not re.fullmatch(r"[0-9a-f]{64}", x_part_sha256):
        raise service.CatalogUploadError(422, "invalid_part_sha256")
    cfg = config(request)
    async with session.begin():
        project = await service.authorize(session, principal, str(project_id), write=True)
        upload = await service.get_upload(session, str(project_id), str(upload_id))
        record = await service.editable_record(session, str(project_id), upload)
        upload = await service.get_upload(session, str(project_id), str(upload_id), lock=True)
        service.require_live(upload)
        if not 1 <= part_number <= upload.total_parts:
            raise service.CatalogUploadError(422, "invalid_part_number")
        size = min(upload.part_size, upload.expected_size - (part_number - 1) * upload.part_size)
        length = request.headers.get("content-length")
        if length is not None and (not length.isdecimal() or int(length) != size):
            raise service.CatalogUploadError(
                413 if length.isdecimal() and int(length) > size else 422, "part_size_mismatch"
            )
        part = await session.scalar(
            select(CatalogUploadPart).where(
                CatalogUploadPart.project_id == str(project_id),
                CatalogUploadPart.upload_id == str(upload_id),
                CatalogUploadPart.part_number == part_number,
            )
        )
        if part and (part.sha256 != x_part_sha256 or part.size_bytes != size):
            raise service.CatalogUploadError(409, "part_conflict")
        if part is None:
            if record is not None:
                service.require_editable(record)
            if upload.status != "uploading":
                raise service.CatalogUploadError(409, "upload_not_uploading")
        key = f"{service.prefix(upload)}/part-{part_number}"

        async def receive(*, validate_only=False):
            try:
                async with asyncio.timeout(cfg.catalog_upload_timeout_seconds):
                    store = storage(request)
                    if validate_only:
                        await store.validate(
                            request.stream(), expected_size=size, sha256=x_part_sha256
                        )
                    else:
                        await store.receive(
                            request.stream(), key=key, expected_size=size, sha256=x_part_sha256
                        )
            except TimeoutError as exc:
                raise service.CatalogUploadError(408, "upload_timeout") from exc
            except UploadStorageError as exc:
                raise service.CatalogUploadError(
                    413 if exc.code == "part_too_large" else 422, exc.code
                ) from exc

        if part is not None:
            await receive(validate_only=True)

        async def action():
            if part is None:
                await receive()
                session.add(
                    CatalogUploadPart(
                        project_id=str(project_id),
                        upload_id=upload.id,
                        part_number=part_number,
                        size_bytes=size,
                        byte_offset=(part_number - 1) * upload.part_size,
                        sha256=x_part_sha256,
                        storage_key=key,
                    )
                )
                upload.received_parts += 1
                upload.received_size += size
                upload.revision += 1
                await session.flush()
            return {
                "part_number": part_number,
                "sha256": x_part_sha256,
                "size_bytes": size,
                "revision": upload.revision,
            }

        data, replay = await execute_idempotently(
            session,
            scope=f"account:{project.account_id}",
            operation=upload_operation_id(project_id, f"{upload_id}:part:{part_number}"),
            key=idempotency_key,
            request_data={"sha256": x_part_sha256, "size_bytes": size},
            action=action,
        )
        if part is not None or replay:
            response.status_code = 200
        return etag(response, data)


@upload_router.post(
    "/{upload_id}/complete",
    response_model=OperationRead,
    status_code=202,
    summary="Завершить загрузку файла",
    description="Ставит сборку и проверку целостности в очередь. Готовность файла — статус ready.",
)
async def finish_upload(
    project_id: UUID,
    upload_id: UUID,
    body: EmptyCommand,
    principal: ProjectManager,
    session: DatabaseSession,
    idempotency_key: IdempotencyKey,
    if_match: str | None = Header(default=None, alias="If-Match"),
):
    expected = service.precondition(if_match)

    async def action():
        upload = await service.get_upload(session, str(project_id), str(upload_id), lock=True)
        return await service.complete_file_upload(session, upload, expected)

    async with session.begin():
        data, _ = await mutate_upload(
            session,
            principal,
            project_id,
            idempotency_key,
            f"{upload_id}:complete",
            {"if_match": if_match},
            action,
        )
        return data
