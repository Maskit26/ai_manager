import re
from datetime import datetime
from uuid import UUID

_EMAIL = re.compile(r"\b[A-Z0-9._%+-]+@[A-Z0-9.-]+\.[A-Z]{2,}\b", re.IGNORECASE)
_PHONE = re.compile(r"(?<!\w)\+?\d(?:[\s().-]*\d){7,14}(?!\w)")


def redact_personal_data(value: str) -> str:
    # A complete, validated ISO timestamp is metadata, not a formatted phone number.
    if re.fullmatch(
        r"\d{4}-\d{2}-\d{2}[T ]\d{2}:\d{2}:\d{2}(?:\.\d+)?(?:Z|[+-]\d{2}:\d{2})?", value
    ):
        try:
            datetime.fromisoformat(value.replace("Z", "+00:00"))
            return value
        except ValueError:
            pass
    try:
        UUID(value)
    except ValueError:
        pass
    else:
        return value

    value = _EMAIL.sub("[REDACTED_EMAIL]", value)

    def redact_phone(match: re.Match[str]) -> str:
        phone = match.group(0)
        digits = re.sub(r"\D", "", phone)
        if (
            8 <= len(digits) <= 15
            and (phone.startswith("+") or re.search(r"[\s().-]", phone))
            and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", phone)
        ):
            return "[REDACTED_PHONE]"
        return phone

    return _PHONE.sub(redact_phone, value)
