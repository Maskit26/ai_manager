"""Check the frontend handoff against the real router and request DTOs."""

import hashlib
import json
import re
from pathlib import Path

from fastapi import FastAPI

from ai_seller_core.api.v1.knowledge import (
    EmbeddingEstimateRequest,
    KnowledgeSettingsUpdate,
)
from ai_seller_core.api.v1.router import router
from ai_seller_core.prices.schemas import (
    CatalogSettingsUpdate,
    ImportCreate,
    ImportStart,
    MappingUpdate,
    ProductSearchRequest,
    SourceUpdate,
    UploadRequest,
)

BASE = "/api/v1/projects/{project_id}/catalog"


def openapi():
    app = FastAPI()
    app.include_router(router)
    return app.openapi()


def test_catalog_openapi_revisions_binary_upload_and_errors():
    spec = openapi()
    for path, method, status in (
        ("/source", "get", "200"),
        ("/source", "put", "200"),
        ("/settings", "get", "200"),
        ("/settings", "patch", "200"),
        ("/imports", "post", "201"),
        ("/imports/{import_id}", "get", "200"),
        ("/uploads", "post", "201"),
        ("/uploads/{upload_id}", "get", "200"),
        ("/imports/{import_id}/mapping", "patch", "200"),
    ):
        prefix = BASE.removesuffix("/catalog") if path.startswith("/uploads") else BASE
        operation = spec["paths"][prefix + path][method]
        assert "ETag" in operation["responses"][status]["headers"]
        for error in ("408", "410", "422", "428", "429"):
            assert operation["responses"][error]["content"]["application/json"]["schema"][
                "$ref"
            ].endswith("/ErrorResponse")
        assert re.search("[А-Яа-я]", operation["summary"])
        assert re.search("[А-Яа-я]", operation["description"])
    upload = spec["paths"][
        BASE.removesuffix("/catalog") + "/uploads/{upload_id}/parts/{part_number}"
    ]["put"]
    assert set(upload["requestBody"]["content"]) == {"application/octet-stream"}
    for status in ("200", "201"):
        assert upload["responses"][status]["content"]["application/json"]["schema"][
            "$ref"
        ].endswith("/PartRead")
        assert "ETag" in upload["responses"][status]["headers"]
    headers = {p["name"]: p for p in upload["parameters"] if p["in"] == "header"}
    assert "If-Match" not in headers
    assert headers["X-Part-SHA256"]["required"] and headers["Idempotency-Key"]["required"]
    assert "Retry-After" in upload["responses"]["429"]["headers"]


def test_catalog_openapi_async_response_shapes_are_not_interchangeable():
    spec = openapi()
    for path in (
        "/uploads/{upload_id}/complete",
        "/imports/{import_id}/preview",
        "/imports/{import_id}/start",
        "/imports/{import_id}/finalize",
        "/search",
    ):
        prefix = BASE.removesuffix("/catalog") if path.startswith("/uploads") else BASE
        schema = spec["paths"][prefix + path]["post"]["responses"]["202"]["content"][
            "application/json"
        ]["schema"]
        assert schema["$ref"].endswith("/OperationRead")
    rebuild = spec["paths"][BASE + "/reindex"]["post"]
    assert rebuild["responses"]["202"]["content"]["application/json"]["schema"]["$ref"].endswith(
        "/CatalogReindexRead"
    )
    assert BASE + "/generations" in spec["paths"]
    cancel = spec["paths"][BASE + "/generations/{generation_id}/cancel"]["post"]
    assert "requestBody" not in cancel
    assert not {p["name"] for p in cancel["parameters"]} & {"If-Match", "Idempotency-Key"}
    export = spec["paths"][BASE + "/imports/{import_id}/errors/export"]["get"]
    assert "text/csv" in export["responses"]["200"]["content"]


def test_bitrix_request_examples_validate_and_csv_checksum_matches():
    guide = (Path(__file__).resolve().parents[1] / "docs" / "PRICES_BITRIX_CONTRACT.md").read_text(
        encoding="utf-8"
    )
    models = {
        model.__name__: model
        for model in (
            SourceUpdate,
            ImportCreate,
            UploadRequest,
            MappingUpdate,
            ImportStart,
            ProductSearchRequest,
            CatalogSettingsUpdate,
            KnowledgeSettingsUpdate,
            EmbeddingEstimateRequest,
        )
    }
    examples = re.findall(r"<!-- dto: (\w+) -->\s*```json\s*(.*?)\s*```", guide, re.S)
    assert {name for name, _ in examples} == set(models)
    for name, body in examples:
        models[name].model_validate_json(body)
    csv = re.search(r"```csv\n(.*?)```", guide, re.S)[1].encode()
    manifest = json.loads(next(body for name, body in examples if name == "ImportCreate"))["files"][
        0
    ]
    assert len(csv) == manifest["size_bytes"]
    assert hashlib.sha256(csv).hexdigest() == manifest["sha256"]


def test_openapi_command_examples_validate_against_their_runtime_models():
    spec = openapi()
    for model in (CatalogSettingsUpdate, ImportCreate, ProductSearchRequest):
        examples = spec["components"]["schemas"][model.__name__]["examples"]
        assert examples
        for body in examples:
            model.model_validate_json(json.dumps(body))
