import hashlib
import time
import zipfile
from datetime import datetime
from decimal import Decimal
from types import SimpleNamespace

import pytest
from openpyxl import Workbook

from ai_seller_core.catalog.normalization import Cell, normalize_row
from ai_seller_core.catalog.readers import FileRows
from ai_seller_core.catalog.report import csv_line
from ai_seller_core.catalog.schemas import CatalogMapping, FileMapping


def normalize(values, fields, **options):
    return normalize_row(
        [value if isinstance(value, Cell) else Cell(value) for value in values],
        columns={field: i + 1 for i, field in enumerate(fields)},
        decimal_separator=options.get("decimal", ","),
        group_separator=options.get("group", " "),
        default_currency="RUB",
        empty_policy=options.get("empty", "clear"),
    )


def test_typed_values_preserve_identifiers_and_explicit_nulls():
    spaced = normalize(["001", "Phone", "1\u00a0234,50"], ["external_id", "name", "price"])
    assert not spaced.errors and spaced.values["price"] == "1234.5"
    row = normalize(
        ["00001", "Phone", "1 234,5000", "0,125", "", Cell(7, number_format="00000"), "да"],
        ["external_id", "name", "price", "stock", "description", "sku", "in_stock"],
    )
    assert not row.errors
    assert row.values == {
        "external_id": "00001",
        "name": "Phone",
        "price": "1234.5",
        "stock": "0.125",
        "description": None,
        "sku": "00007",
        "in_stock": True,
        "currency": "RUB",
    }
    assert "description" in row.present_fields and "old_price" not in row.present_fields


@pytest.mark.parametrize(
    "bad", ["NaN", "Infinity", "-1", "12 34,50", "1,12345", "1.25", True, Decimal("NaN")]
)
def test_bad_prices_are_rejected_without_values_in_errors(bad):
    row = normalize(["001", "Phone", bad], ["external_id", "name", "price"])
    assert row.errors and row.errors[0]["field"] == "price"
    assert "value" not in row.errors[0]
    assert "price" not in row.values


def test_formula_missing_column_and_timezone_errors():
    boolean = normalize(["001", "Phone", Decimal("1.0")], ["external_id", "name", "in_stock"])
    assert not boolean.errors and boolean.values["in_stock"] is True
    row = normalize(
        [Cell('=HYPERLINK("https://evil")', True), "Phone", datetime(2026, 1, 1)],
        ["external_id", "name", "price_valid_until"],
    )
    assert {e["code"] for e in row.errors} == {"formula_not_allowed", "timezone_required"}
    short = normalize_row(
        [Cell("001")],
        columns={"external_id": 1, "name": 2},
        decimal_separator=".",
        group_separator="",
        default_currency=None,
    )
    assert short.errors[0]["code"] == "column_missing"


def test_attributes_are_declared_and_csv_formula_is_escaped():
    retained = normalize(
        ["001", "Phone", ""], ["external_id", "name", "description"], empty="retain"
    )
    assert "description" not in retained.present_fields and "description" not in retained.values
    with pytest.raises(ValueError):
        CatalogMapping.model_validate(
            {
                "files": [
                    {
                        "file_key": "main",
                        "columns": {"external_id": 1, "name": 2, "attributes.color": 3},
                    }
                ]
            }
        )
    row = normalize(["001", "Phone", "red"], ["external_id", "name", "attributes.color"])
    assert not row.errors and row.values["attributes"] == {"color": "red"}
    assert csv_line(["=2+2", "\t=1+1", "+cmd"]).decode().startswith("'=2+2,'\t=1+1,'+cmd")


def test_full_xlsx_reader_preserves_raw_decimal_and_ignores_false_dimension(tmp_path):
    original = tmp_path / "original.xlsx"
    book = Workbook()
    sheet = book.active
    sheet.title = "Products"
    sheet.append(["id", "name", "price", "currency"])
    sheet.append([7, "Phone", 12.125, "RUB"])
    sheet["A2"].number_format = "0000"
    book.save(original)
    file = tmp_path / "precise.xlsx"
    with zipfile.ZipFile(original) as source, zipfile.ZipFile(file, "w") as target:
        for item in source.infolist():
            data = source.read(item.filename)
            if item.filename == "xl/worksheets/sheet1.xml":
                data = data.replace(b"<v>12.125</v>", b"<v>12345678901234.1234</v>")
                data = data.replace(b'ref="A1:D2"', b'ref="A1:A1"')
            target.writestr(item, data)
    upload = SimpleNamespace(
        format="xlsx",
        expected_size=file.stat().st_size,
        sha256=hashlib.sha256(file.read_bytes()).hexdigest(),
    )
    choice = FileMapping(
        file_key="main",
        sheets=["Products"],
        columns={"external_id": 1, "name": 2, "price": 3, "currency": 4},
    )
    reader = FileRows(file, upload, CatalogMapping(), choice, time.monotonic() + 10)
    try:
        rows = reader.take(100, 1024**2)
        assert len(rows) == 1
        row = normalize_row(
            rows[0].cells,
            columns=choice.columns,
            decimal_separator=",",
            group_separator=" ",
            default_currency=None,
        )
        assert not row.errors and row.values["external_id"] == "0007"
        assert row.values["price"] == "12345678901234.1234"
    finally:
        reader.close()
