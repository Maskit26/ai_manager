import asyncio
import hashlib
import io
import zipfile

import pytest
from fastapi import HTTPException

from ai_seller_core.persistence.knowledge_service import inspect_original


def test_bounded_library_extraction_chunks_and_failures(tmp_path, knowledge_file_factory):
    pdf_bytes = knowledge_file_factory["pdf"]
    docx_bytes = knowledge_file_factory["docx"]
    from ai_seller_core.knowledge.readers import ExtractionError, extract_document

    async def verify():
        for format, data in (
            ("pdf", pdf_bytes()),
            ("docx", docx_bytes()),
            ("txt", "Текст инструкции. token=private-key-value".encode()),
        ):
            path = tmp_path / ("source." + format)
            path.write_bytes(data)
            result = await extract_document(
                path, format, hashlib.sha256(data).hexdigest(), max_tokens=128
            )
            repeated = await extract_document(
                path, format, hashlib.sha256(data).hexdigest(), max_tokens=128
            )
            assert result == repeated
            assert result["chunks"] and "private@example.test" not in result["content"]
            assert "private-key-value" not in result["content"]
            for chunk in result["chunks"]:
                assert len(chunk["content"].encode()) + 32 <= 128
                assert (
                    chunk["content_hash"] == hashlib.sha256(chunk["content"].encode()).hexdigest()
                )
                assert chunk["source_metadata"]["spans"][0]["format"] == format
        for format, data, code in (
            ("pdf", pdf_bytes(encrypted=True), "knowledge_document_protected"),
            ("pdf", pdf_bytes(blank=True), "knowledge_document_pdf_no_text"),
            ("pdf", b"%PDF-1.7 broken", "knowledge_document_corrupt"),
            ("docx", b"broken zip", "knowledge_document_corrupt"),
            ("txt", b" ", "knowledge_document_empty"),
            ("txt", b"\xff", "knowledge_document_encoding_unsupported"),
            ("txt", b"a" * 500001, "knowledge_document_limit_exceeded"),
        ):
            path = tmp_path / ("error." + format)
            path.write_bytes(data)
            with pytest.raises(ExtractionError) as caught:
                await extract_document(path, format, hashlib.sha256(data).hexdigest())
            assert caught.value.code == code
        path = tmp_path / "timeout.txt"
        path.write_bytes(b"valid text")
        with pytest.raises(ExtractionError, match="knowledge_document_timeout"):
            await extract_document(
                path, "txt", hashlib.sha256(path.read_bytes()).hexdigest(), timeout=0.001
            )

    asyncio.run(verify())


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
