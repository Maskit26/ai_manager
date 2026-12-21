"""CSV transport escaping, independent of validation messages and supplier data."""

import csv
import io
import json
import unicodedata

FIELDS = [
    "row_number",
    "file_key",
    "filename",
    "sheet_name",
    "source_row_number",
    "field",
    "code",
    "message",
    "severity",
    "blocks_snapshot",
    "details",
]


def csv_line(values):
    escaped = []
    for value in values:
        value = "" if value is None else str(value)
        probe = unicodedata.normalize("NFKC", value).lstrip(" \t\r\n\ufeff\u200b")
        if probe.startswith(("=", "+", "-", "@")) or value.startswith(("\t", "\r", "\n")):
            value = "'" + value
        escaped.append(value)
    target = io.StringIO(newline="")
    csv.writer(target, lineterminator="\r\n").writerow(escaped)
    return target.getvalue().encode("utf-8")


def error_csv_row(item):
    return csv_line(
        [
            json.dumps(item[field], ensure_ascii=False) if field == "details" else item[field]
            for field in FIELDS
        ]
    )
