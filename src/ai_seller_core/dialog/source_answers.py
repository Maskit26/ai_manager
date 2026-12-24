"""Validate provenance and render customer-facing references, never internal URLs."""

from __future__ import annotations

import asyncio
import re
from copy import deepcopy
from ipaddress import ip_address
from urllib.parse import urlsplit

from ai_seller_core.persistence.safe_json import redact_sensitive_data

_UUID = r"[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}"
_INTERNAL = re.compile(
    rf"kb:{_UUID}:{_UUID}|price:{_UUID}|(?:kb|price|knowledge|file|storage)://?|"
    r"(?<![\w/])/(?:api|knowledge)/|"
    r"https?://(?:localhost|127\.|10\.|192\.168\.|172\.(?:1[6-9]|2\d|3[01])\.)",
    re.I,
)
_SECRET = re.compile(
    r"(?:api[_ -]?key|access[_ -]?token|password|пароль|секретный ключ)\s*[:=]\s*\S+",
    re.I,
)
_URL = re.compile(r"https?://[^\s<>\"'\[\]()`]+", re.I)
_MARKDOWN_LINK = re.compile(r"\[[^\]\n]*\]\(([^\s)]+)\)")
_UNSAFE_LINK = re.compile(r"(?:javascript|data|file|storage|kb):|<\s*a\b", re.I)
_PRICE_FIELD = re.compile(r"\{\{([1-9]\d*)\}\}")


def public_urls(text: str) -> set[str]:
    """Collect public HTTP links without fetching them or resolving hostnames."""
    result = set()
    for match in _URL.finditer(text):
        value = match.group().rstrip(".,;!?")
        try:
            parsed = urlsplit(value)
            host = (parsed.hostname or "").lower().rstrip(".")
            if not host or parsed.username or parsed.password or _INTERNAL.search(value):
                continue
            if parsed.path.startswith("/api/v1/"):
                continue
            if host == "localhost" or host.endswith((".localhost", ".local", ".internal")):
                continue
            try:
                if not ip_address(host).is_global:
                    continue
            except ValueError:
                if "." not in host:
                    continue
            result.add(value)
        except ValueError:
            continue
    return result


def safe_label(value: object, limit: int = 160) -> str:
    value = redact_sensitive_data(str("" if value is None else value), mask_personal_data=True)
    if _SECRET.search(value):
        return "Источник"
    value = re.sub(r"(?:https?://|file:|kb:|storage:)\S+", "ссылка", value, flags=re.I)
    value = re.sub(r"[\x00-\x1f\x7f\[\]<>`\\()]|[\u202a-\u202e\u2066-\u2069]", " ", value)
    return " ".join(value.split())[:limit]


def fallback_text(reason: str) -> str:
    if reason == "no_material":
        return "В доступных материалах нет ответа на этот вопрос. Уточните, пожалуйста, вопрос."
    if reason == "search_unavailable":
        return (
            "Сейчас не удалось проверить информацию по источникам. "
            "Попробуйте позже или уточните вопрос."
        )
    if reason == "secret":
        return "Не могу передавать пароли, ключи доступа и другие секреты. Чем ещё могу помочь?"
    return "Не удалось подтвердить ответ по доступным источникам. Уточните, пожалуйста, вопрос."


class AnswerSources:
    def __init__(self):
        self.references: dict[str, dict[str, object]] = {}
        self.attempted = False
        self.unavailable = False
        self.urls: dict[str, set[str]] = {}
        self.fields: dict[str, tuple[str, str]] = {}

    def prepare(self, name: str, result: dict[str, object]) -> dict[str, object]:
        result = deepcopy(result)
        if name in {"search_products", "get_product"}:
            for card in result.get("products", []):
                if isinstance(card, dict) and re.fullmatch(_UUID, str(card.get("id", ""))):
                    card["reference_id"] = f"price:{card['id']}"
                    # The LLM composes prose; the backend supplies current commercial values.
                    for field in ("price", "currency", "stock", "in_stock", "sku"):
                        if field in card:
                            key = (card["reference_id"], field)
                            token = next(
                                (token for token, value in self.fields.items() if value == key),
                                None,
                            )
                            if token is None:
                                token = str(len(self.fields) + 1)
                                self.fields[token] = key
                            card[field] = "{{" + token + "}}"
        return result

    def observe(self, name: str, result: dict[str, object]):
        if name not in {"knowledge.search", "search_products", "get_product"}:
            return
        self.attempted = True
        self.unavailable |= result.get("outcome") in {"unavailable", "not_ready"}
        if name == "knowledge.search":
            for chunk in result.get("chunks", []):
                if not isinstance(chunk, dict) or not isinstance(chunk.get("source"), dict):
                    continue
                source = chunk.get("source", {})
                reference_id = source.get("reference_id", "")
                expected = f"kb:{result.get('generation_id')}:{chunk.get('chunk_id')}"
                if (
                    reference_id != expected
                    or not re.fullmatch(rf"kb:{_UUID}:{_UUID}", reference_id)
                    or not re.fullmatch(_UUID, str(chunk.get("document_id", "")))
                    or type(chunk.get("version")) is not int
                    or chunk["version"] < 1
                    or not chunk.get("content")
                ):
                    continue
                self.references[reference_id] = {
                    "tool_name": name,
                    "reference_id": reference_id,
                    "generation_id": result["generation_id"],
                    "chunk_id": chunk["chunk_id"],
                    "document_id": chunk["document_id"],
                    "version": chunk["version"],
                }
                self.urls[reference_id] = public_urls(str(chunk["content"]))
        else:
            for card in result.get("products", []):
                if not isinstance(card, dict) or not re.fullmatch(_UUID, str(card.get("id", ""))):
                    continue
                reference_id = card.get("reference_id")
                if reference_id == f"price:{card['id']}":
                    self.references[reference_id] = {
                        "tool_name": name,
                        "reference_id": reference_id,
                        "product_id": card["id"],
                    }
                    self.urls[reference_id] = public_urls(str(card))

    async def finish(
        self,
        *,
        text: str,
        citations: tuple[str, ...],
        question: str,
        tools,
        project_id: str,
        session_id: str,
        allowed_names: list[str],
        trusted_text: str = "",
        response_kind: str = "answer",
    ):
        if _SECRET.search(text):
            return fallback_text("secret"), "secret"
        plain_text = _PRICE_FIELD.sub("", text)
        if _INTERNAL.search(plain_text) or _UNSAFE_LINK.search(plain_text):
            return fallback_text("invalid_source"), "invalid_source"
        if len(set(citations)) != len(citations) or any(
            c not in self.references for c in citations
        ):
            return fallback_text("invalid_source"), "invalid_source"
        conversational = response_kind in {"clarification", "conversation"} and not citations
        if self.attempted and not self.references and not conversational:
            reason = "search_unavailable" if self.unavailable else "no_material"
            return fallback_text(reason), reason
        if not citations:
            if (
                (self.references and not conversational)
                or "{{price:" in text
                or _PRICE_FIELD.search(text)
                or not self._links_allowed(text, public_urls(trusted_text))
            ):
                return fallback_text("invalid_source"), "invalid_source"
            reason = "uncited_conversation" if conversational and self.attempted else None
            return redact_sensitive_data(text, mask_personal_data=True), reason
        validate = getattr(tools, "validate_sources", None)
        try:
            verified = (
                await asyncio.wait_for(
                    validate(
                        project_id=project_id,
                        session_id=session_id,
                        references=[self.references[c] for c in citations],
                        allowed_names=allowed_names,
                    ),
                    timeout=30,
                )
                if callable(validate)
                else None
            )
        except Exception:
            verified = None
        if (
            not isinstance(verified, list)
            or not verified
            or len(verified) != len(citations)
            or any(
                not isinstance(item, dict)
                or item.get("reference_id") != reference_id
                or item.get("kind") not in ("knowledge", "prices")
                or (
                    item.get("kind") == "knowledge"
                    and (type(item.get("version")) is not int or item["version"] < 1)
                )
                or (item.get("kind") == "prices" and not isinstance(item.get("card"), dict))
                for item, reference_id in zip(verified, citations, strict=True)
            )
        ):
            return fallback_text("invalid_source"), "invalid_source"
        allowed_urls = public_urls(trusted_text)
        for reference_id in citations:
            allowed_urls.update(self.urls.get(reference_id, set()))
        if not self._links_allowed(text, allowed_urls):
            return fallback_text("invalid_source"), "invalid_source"
        cards = {
            item["reference_id"]: item["card"] for item in verified if item["kind"] == "prices"
        }
        try:
            text = _PRICE_FIELD.sub(
                lambda match: self._price_value(
                    cards, *self.fields.get(match.group(1), (None, None))
                ),
                text,
            )
        except ValueError:
            return fallback_text("invalid_source"), "invalid_source"
        if "{{price:" in text or _PRICE_FIELD.search(text):
            return fallback_text("invalid_source"), "invalid_source"
        text = redact_sensitive_data(text, mask_personal_data=True)
        notes = []
        for number, item in enumerate(verified, 1):
            title = safe_label(item.get("title") or item.get("filename") or "Источник")
            if item["kind"] == "prices":
                card = item["card"]
                fields = card.get("authoritative_fields") or []
                price = card.get("price") if "price" in fields else None
                detail = (
                    f"{price} {safe_label(card.get('currency'), 12)}"
                    if price is not None
                    else "цена требует уточнения"
                )
                stock = card.get("in_stock") if "in_stock" in fields else None
                if stock is not None:
                    detail += ", в наличии" if stock else ", нет в наличии"
                if "stock" in fields and card.get("stock") is not None:
                    detail += f", остаток {card['stock']}"
                if "sku" in fields and card.get("sku"):
                    detail += f", артикул {safe_label(card['sku'], 80)}"
                notes.append(f"[{number}] {title} — {detail}. Источник: актуальный прайс.")
            else:
                locations = item.get("locations") or []
                location = next(
                    (
                        p
                        for p in (item.get("locations") or [])
                        if isinstance(p, dict) and "page" in p
                    ),
                    None,
                )
                suffix = f", стр. {location['page']}" if location else ""
                if not suffix:
                    paragraph = next(
                        (p for p in locations if isinstance(p, dict) and "paragraph" in p), None
                    )
                    if paragraph:
                        suffix = f", абзац {paragraph['paragraph']}"
                    elif "text_start" in item:
                        suffix = f", позиция {item['text_start']}"
                notes.append(f"[{number}] {title}, версия {item['version']}{suffix}.")
        return text.rstrip() + "\n\nИсточники:\n" + "\n".join(notes), None

    @staticmethod
    def _links_allowed(text: str, allowed: set[str]) -> bool:
        # An URL is data, not evidence that an entire answer is correct.
        matches = list(_URL.finditer(text))
        schemes = list(re.finditer(r"\b[a-z][a-z0-9+.-]*://", text, re.I))
        if len(schemes) != len(matches):
            return False
        found = {match.group().rstrip(".,;!?") for match in matches}
        if any(
            match.group(1).rstrip(".,;!?") not in found for match in _MARKDOWN_LINK.finditer(text)
        ):
            return False
        return found <= allowed and found <= public_urls(text)

    @staticmethod
    def _price_value(cards: dict, reference_id: str, field: str) -> str:
        card = cards.get(reference_id)
        if card is None:
            raise ValueError("Price reference was not validated")
        fields = set(card.get("authoritative_fields") or [])
        if "price" in fields:
            fields.add("currency")
        if field not in fields or card.get(field) is None:
            return "требует уточнения"
        value = card[field]
        if field == "in_stock":
            return "в наличии" if value else "нет в наличии"
        return safe_label(value, 160)
