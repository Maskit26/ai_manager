"""Bounded full-file CSV/XLSX readers. No business actions or formula evaluation."""

import csv
import hashlib
import time
import zipfile
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation

from defusedxml.ElementTree import iterparse
from openpyxl import load_workbook
from openpyxl.utils.cell import coordinate_to_tuple, get_column_letter

from ai_seller_core.catalog.normalization import Cell
from ai_seller_core.catalog.upload_storage import BoundedLines, UploadStorageError


@dataclass
class SourceRow:
    sheet: str
    number: int
    cells: list[Cell]
    invalid_width: bool = False


def numeric_rows(source):
    """Keep the original numeric lexeme; float conversion must not round commercial facts."""
    stack = []
    last_row = 0
    for event, element in iterparse(source, events=("start", "end"), forbid_dtd=True):
        if event == "start":
            stack.append(element)
            continue
        if element.tag.rsplit("}", 1)[-1] == "row":
            values = {}
            number = int(element.get("r", str(last_row + 1)))
            last_row = number
            column = 0
            for cell in element:
                if cell.tag.rsplit("}", 1)[-1] != "c" or cell.get("t", "n") != "n":
                    continue
                coordinate = cell.get("r")
                column = coordinate_to_tuple(coordinate)[1] if coordinate else column + 1
                coordinate = coordinate or f"{get_column_letter(column)}{number}"
                for child in cell:
                    if child.tag.rsplit("}", 1)[-1] == "v" and child.text:
                        try:
                            values[coordinate] = Decimal(child.text)
                        except InvalidOperation:
                            raise UploadStorageError("invalid_xlsx_number") from None
            yield number, values
            if len(stack) > 1:
                stack[-2].remove(element)
            element.clear()
        stack.pop()


class FileRows:
    def __init__(self, path, upload, mapping, choice, deadline):
        self.path, self.upload, self.mapping, self.choice = path, upload, mapping, choice
        self.deadline = deadline
        self.sheets = {}
        self.blank_rows = 0
        self.iterator = self._rows()
        self.buffer = None
        self.finished = False
        self.failure = None

    def _rows(self):
        with self.path.open("rb") as source:
            if self.path.stat().st_size != self.upload.expected_size:
                raise UploadStorageError("file_size_mismatch")
            digest = hashlib.sha256()
            while chunk := source.read(256 * 1024):
                digest.update(chunk)
                if time.monotonic() > self.deadline:
                    raise UploadStorageError("parse_time_limit")
            if digest.hexdigest() != self.upload.sha256:
                raise UploadStorageError("file_checksum_mismatch")
        if self.upload.format == "csv":
            with self.path.open(encoding=self.mapping.encoding, newline="") as source:
                lines = BoundedLines(source)
                reader = csv.reader(
                    lines,
                    delimiter="\t" if self.mapping.delimiter == "tab" else self.mapping.delimiter,
                    strict=True,
                )
                header_seen, width = False, 0
                self.sheets[""] = 0
                while True:
                    number = reader.line_num + 1
                    try:
                        row = next(reader)
                    except StopIteration:
                        break
                    lines.record_chars = 0
                    if time.monotonic() > self.deadline:
                        raise UploadStorageError("parse_time_limit")
                    if number < self.choice.header_row:
                        continue
                    if len(row) > 100:
                        raise UploadStorageError("column_limit_exceeded")
                    if not header_seen:
                        width, header_seen = len(row), True
                        if not width or max(self.choice.columns.values()) > width:
                            raise UploadStorageError("invalid_mapping_columns")
                        continue
                    if not any(value.strip() for value in row):
                        self.blank_rows += 1
                        continue
                    # Preserve a missing column as absent, not a nullable empty cell.
                    self.sheets[""] += 1
                    yield SourceRow("", number, [Cell(value) for value in row], len(row) != width)
                if not header_seen:
                    raise UploadStorageError("header_missing")
            return
        with self.path.open("rb") as binary:
            workbook = load_workbook(binary, read_only=True, data_only=False, keep_links=False)
            try:
                archive = zipfile.ZipFile(self.path)
                for name in self.choice.sheets:
                    if name not in workbook.sheetnames or workbook[name].sheet_state != "visible":
                        raise UploadStorageError("invalid_sheet_selection")
                    sheet = workbook[name]
                    # Do not trust an understated OOXML dimension (e.g. A1:A1).
                    sheet.reset_dimensions()
                    self.sheets[name] = 0
                    header_seen = False
                    raw_source = archive.open(sheet._worksheet_path.lstrip("/"))
                    raw_iterator = numeric_rows(raw_source)
                    upcoming = next(raw_iterator, None)
                    for number, row in enumerate(sheet.iter_rows(max_col=101), 1):
                        raw = upcoming[1] if upcoming and upcoming[0] == number else {}
                        if upcoming and upcoming[0] == number:
                            upcoming = next(raw_iterator, None)
                        if time.monotonic() > self.deadline:
                            raise UploadStorageError("parse_time_limit")
                        if number < self.choice.header_row:
                            continue
                        if row[100].value is not None:
                            raise UploadStorageError("column_limit_exceeded")
                        if not header_seen:
                            header_seen = True
                            width = max(
                                (i + 1 for i, c in enumerate(row) if c.value not in (None, "")),
                                default=0,
                            )
                            if any(
                                row[index - 1].value is None
                                for index in self.choice.columns.values()
                            ):
                                raise UploadStorageError("invalid_mapping_columns")
                            continue
                        if not any(c.value is not None for c in row[:100]):
                            self.blank_rows += 1
                            continue
                        self.sheets[name] += 1
                        yield SourceRow(
                            name,
                            number,
                            [
                                Cell(
                                    raw.get(getattr(c, "coordinate", None), c.value)
                                    if not getattr(c, "is_date", False)
                                    else c.value,
                                    c.data_type == "f",
                                    getattr(c, "number_format", "General"),
                                )
                                for c in row[:100]
                            ],
                            any(c.value not in (None, "") for c in row[width:100]),
                        )
                    raw_iterator.close()
                    raw_source.close()
                    if not header_seen:
                        raise UploadStorageError("header_missing")
            finally:
                workbook.close()
                if "raw_iterator" in locals():
                    raw_iterator.close()
                    raw_source.close()
                if "archive" in locals():
                    archive.close()

    def take(self, max_rows, max_bytes):
        if self.failure is not None:
            raise self.failure
        result, size = [], 0
        while len(result) < max_rows:
            row = self.buffer
            if row is None:
                try:
                    row = next(self.iterator)
                except StopIteration:
                    self.finished = True
                    break
                except Exception as exc:
                    if not result:
                        raise
                    self.failure = exc
                    break
            self.buffer = None
            row_bytes = sum(len(str(c.value)) if c.value is not None else 0 for c in row.cells)
            if result and size + row_bytes > max_bytes:
                self.buffer = row
                break
            result.append(row)
            size += row_bytes
        return result

    def close(self):
        self.iterator.close()
