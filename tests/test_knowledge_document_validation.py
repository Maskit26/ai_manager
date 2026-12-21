import io
import zipfile

import pytest
from fastapi import HTTPException

from ai_seller_core.persistence.knowledge_service import inspect_original


def test_actual_ooxml_type_and_bounds():
    def original(manifest):
        result = io.BytesIO()
        with zipfile.ZipFile(result, "w") as archive:
            archive.writestr("[Content_Types].xml", manifest)
            archive.writestr("word/document.xml", "<document/>")
        return result

    valid = original(
        '<Types><Override PartName="/word/document.xml" '
        'ContentType="application/vnd.openxmlformats-officedocument.'
        'wordprocessingml.document.main+xml"/></Types>'
    )
    assert inspect_original(valid, "guide.docx")[0] == "docx"
    for manifest in (
        "<Types/>",
        "x" * 65537,
        '<!DOCTYPE x [<!ENTITY x "boom">]><Types>&x;</Types>',
    ):
        with pytest.raises(HTTPException):
            inspect_original(original(manifest), "guide.docx")
    with pytest.raises(HTTPException):
        inspect_original(io.BytesIO(b"%PDF-1.7"), "guide.txt")


def test_single_receiver_has_no_document_multipart():
    from fastapi import FastAPI

    from ai_seller_core.api.v1.router import router

    app = FastAPI()
    app.include_router(router)
    routes = {
        (path, method.upper())
        for path, methods in app.openapi()["paths"].items()
        for method in methods
    }
    assert (
        "/api/v1/projects/{project_id}/uploads/{upload_id}/parts/{part_number}",
        "PUT",
    ) in routes
    assert not any("/catalog/uploads/" in path for path, _ in routes)
    from ai_seller_core.api.v1.knowledge import DocumentCreate

    assert set(DocumentCreate.model_fields) == {"upload_id", "title", "replaces_document_id"}
