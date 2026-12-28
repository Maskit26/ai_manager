import os

os.environ.setdefault("APP_ENV", "production")


import io

import pytest


def pdf_bytes(text="Knowledge document text", *, encrypted=False, blank=False):
    from pypdf import PdfWriter
    from pypdf.generic import DecodedStreamObject, DictionaryObject, NameObject

    writer = PdfWriter()
    page = writer.add_blank_page(width=612, height=792)
    if not blank:
        font = DictionaryObject(
            {
                NameObject("/Type"): NameObject("/Font"),
                NameObject("/Subtype"): NameObject("/Type1"),
                NameObject("/BaseFont"): NameObject("/Helvetica"),
            }
        )
        page[NameObject("/Resources")] = DictionaryObject(
            {NameObject("/Font"): DictionaryObject({NameObject("/F1"): writer._add_object(font)})}
        )
        stream = DecodedStreamObject()
        stream.set_data(f"BT /F1 12 Tf 72 720 Td ({text}) Tj ET".encode())
        page[NameObject("/Contents")] = writer._add_object(stream)
    if encrypted:
        writer.encrypt("test-password")
    result = io.BytesIO()
    writer.write(result)
    return result.getvalue()


def docx_bytes():
    from docx import Document

    document = Document()
    document.add_heading("Manual section", level=1)
    document.add_paragraph("Customer email: private@example.test. token=very-private-value")
    document.add_table(rows=1, cols=1).cell(0, 0).text = "Table paragraph"
    result = io.BytesIO()
    document.save(result)
    return result.getvalue()


@pytest.fixture
def knowledge_file_factory():
    return {"pdf": pdf_bytes, "docx": docx_bytes}
