"""Deterministic typed facts from declared columns, without coercing away source errors."""

import json
import math
import re
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, InvalidOperation
from urllib.parse import urlsplit


@dataclass
class Cell:
    value: object
    formula: bool = False
    number_format: str = "General"


@dataclass
class NormalizedRow:
    values: dict
    present_fields: list[str]
    errors: list[dict]


LENGTHS = {
    "external_id": 255,
    "sku": 255,
    "parent_external_id": 255,
    "name": 500,
    "brand": 255,
    "category": 255,
    "unit": 32,
    "description": 16384,
}
DECIMALS = {"price", "old_price", "stock", "min_order_quantity", "package_multiple"}
POSITIVE = {"min_order_quantity", "package_multiple"}
DATES = {"price_valid_until", "stock_valid_until"}


class InvalidField(ValueError):
    pass


def decimal_value(value, separator, grouping):
    if isinstance(value, bool):
        raise InvalidField("invalid_decimal")
    if isinstance(value, str):
        value = value.strip()
        if grouping == " ":
            value = value.replace("\u00a0", " ").replace("\u202f", " ")
        if len(value) > 100:
            raise InvalidField("invalid_decimal")
        # Scientific notation and ambiguous grouping in text are deliberately rejected.
        plain = value
        if grouping:
            integer, _, fractional = plain.partition(separator)
            if grouping in integer and not re.fullmatch(
                r"[0-9]{1,3}(?:" + re.escape(grouping) + r"[0-9]{3})+", integer
            ):
                raise InvalidField("invalid_grouping")
            if grouping in fractional:
                raise InvalidField("invalid_grouping")
            plain = plain.replace(grouping, "")
        if not re.fullmatch(r"[0-9]+(?:" + re.escape(separator) + r"[0-9]+)?", plain):
            raise InvalidField("invalid_decimal")
        value = plain.replace(separator, ".")
    elif not isinstance(value, (int, float, Decimal)):
        raise InvalidField("invalid_decimal")
    try:
        number = Decimal(str(value))
        if not number.is_finite() or not 0 <= number < Decimal("100000000000000"):
            raise InvalidField("decimal_out_of_range")
        if number != number.quantize(Decimal("0.0001")):
            raise InvalidField("decimal_precision")
    except InvalidOperation as exc:
        raise InvalidField("invalid_decimal") from exc
    text = format(number, "f")
    return text.rstrip("0").rstrip(".") if "." in text else text


def url_value(value):
    if not isinstance(value, str) or len(value) > 2048 or any(ord(c) < 33 for c in value):
        raise InvalidField("invalid_url")
    try:
        url = urlsplit(value)
        if (
            url.scheme not in {"http", "https"}
            or not url.hostname
            or url.username is not None
            or url.password is not None
        ):
            raise InvalidField("invalid_url")
        _ = url.port
    except ValueError as exc:
        raise InvalidField("invalid_url") from exc
    return value


def text_value(cell, key):
    value = cell.value
    if key in {"external_id", "sku", "parent_external_id"} and isinstance(
        value, (int, float, Decimal)
    ):
        finite = value.is_finite() if isinstance(value, Decimal) else math.isfinite(value)
        if (
            isinstance(value, bool)
            or not finite
            or value < 0
            or value >= Decimal("1e255")
            or int(value) != value
        ):
            raise InvalidField("invalid_identifier")
        value = str(int(value))
        if re.fullmatch(r"0{1,255}", cell.number_format):
            value = value.zfill(len(cell.number_format))
    if not isinstance(value, str):
        raise InvalidField("invalid_text")
    value = value.strip()
    allowed = "\n\r\t" if key == "description" else ""
    if len(value) > LENGTHS[key] or any(
        (ord(c) < 32 or ord(c) == 127) and c not in allowed for c in value
    ):
        raise InvalidField("invalid_text_length_or_control")
    return value


def normalize_row(
    cells, *, columns, decimal_separator, group_separator, default_currency, empty_policy="retain"
):
    values, present, errors = {}, [], []
    for key, index in columns.items():
        if index > len(cells):
            errors.append(
                {
                    "field": key,
                    "code": "column_missing",
                    "message": "В строке отсутствует колонка.",
                    "severity": "error",
                }
            )
            continue
        cell = cells[index - 1]
        value = cell.value.strip() if isinstance(cell.value, str) else cell.value
        if (
            empty_policy == "retain"
            and not cell.formula
            and key not in {"external_id", "name"}
            and (value is None or value == "")
        ):
            continue
        present.append(key)
        try:
            if cell.formula:
                raise InvalidField("formula_not_allowed")
            if key.startswith("attributes."):
                if value is None or value == "":
                    normalized = None
                elif (
                    isinstance(value, str)
                    and len(value) <= 255
                    and not any(ord(c) < 32 for c in value)
                ):
                    normalized = value
                else:
                    raise InvalidField("invalid_attribute")
                values.setdefault("attributes", {})[key[11:]] = normalized
            elif value is None or value == "":
                if key in {"external_id", "name"}:
                    raise InvalidField("required_value")
                values[key] = [] if key == "images" else None
            elif key in LENGTHS:
                values[key] = text_value(cell, key)
            elif key in DECIMALS:
                values[key] = decimal_value(value, decimal_separator, group_separator)
                if key in POSITIVE and Decimal(values[key]) <= 0:
                    raise InvalidField("positive_value_required")
            elif key == "currency":
                if not isinstance(value, str) or not re.fullmatch("[A-Za-z]{3}", value):
                    raise InvalidField("invalid_currency")
                values[key] = value.upper()
            elif key == "in_stock":
                if isinstance(value, bool):
                    values[key] = value
                elif isinstance(value, (int, float, Decimal)) and value in (0, 1):
                    values[key] = bool(value)
                elif str(value).strip().lower() in {
                    "true",
                    "yes",
                    "да",
                    "1",
                    "false",
                    "no",
                    "нет",
                    "0",
                }:
                    values[key] = str(value).strip().lower() in {"true", "yes", "да", "1"}
                else:
                    raise InvalidField("invalid_boolean")
            elif key in DATES:
                if isinstance(value, str):
                    value = datetime.fromisoformat(value.replace("Z", "+00:00"))
                if not isinstance(value, datetime) or value.tzinfo is None:
                    raise InvalidField("timezone_required")
                values[key] = value.isoformat()
            elif key == "url":
                values[key] = url_value(value)
            elif key == "images":
                items = (
                    json.loads(value)
                    if isinstance(value, str) and value.startswith("[")
                    else (value.split("|") if isinstance(value, str) else value)
                )
                if not isinstance(items, list) or len(items) > 20:
                    raise InvalidField("invalid_images")
                values[key] = [
                    url_value(item.strip() if isinstance(item, str) else item) for item in items
                ]
            else:
                raise InvalidField("unknown_field")
        except (ValueError, TypeError, OverflowError, InvalidOperation) as exc:
            code = str(exc) if isinstance(exc, InvalidField) else "invalid_value"
            values.pop(key, None)
            errors.append(
                {
                    "field": key,
                    "code": code,
                    "message": "Значение поля не прошло проверку.",
                    "severity": "error",
                }
            )
    if "currency" not in columns and default_currency and values.get("price") is not None:
        values["currency"] = default_currency
        present.append("currency")
    if values.get("price") is not None and not values.get("currency"):
        errors.append(
            {
                "field": "currency",
                "code": "currency_required",
                "message": "Для цены нужна валюта.",
                "severity": "error",
            }
        )
    return NormalizedRow(values, sorted(present), errors)
