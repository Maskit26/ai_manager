from __future__ import annotations

import base64
import binascii
import hashlib
import hmac
import secrets

_HASH_ITERATIONS = 120_000
_HASH_ALGORITHM = "pbkdf2_sha256"


def hash_webhook_secret(secret: str) -> str:
    salt = secrets.token_bytes(16)
    digest = hashlib.pbkdf2_hmac(
        "sha256",
        secret.encode("utf-8"),
        salt,
        _HASH_ITERATIONS,
        dklen=32,
    )
    encoded_salt = base64.urlsafe_b64encode(salt).decode("ascii").rstrip("=")
    encoded_digest = base64.urlsafe_b64encode(digest).decode("ascii").rstrip("=")
    return f"{_HASH_ALGORITHM}${_HASH_ITERATIONS}${encoded_salt}${encoded_digest}"


def _decode_base64(value: str) -> bytes:
    padded_value = value + "=" * (-len(value) % 4)
    return base64.b64decode(padded_value, altchars=b"-_", validate=True)


def verify_webhook_secret(secret: str, stored_hash: str) -> bool:
    parts = stored_hash.split("$")
    if len(parts) != 4 or parts[0] != _HASH_ALGORITHM:
        return False
    try:
        iterations = int(parts[1])
        if iterations != _HASH_ITERATIONS:
            return False
        salt = _decode_base64(parts[2])
        expected_digest = _decode_base64(parts[3])
    except (ValueError, binascii.Error):
        return False

    actual_digest = hashlib.pbkdf2_hmac(
        "sha256",
        secret.encode("utf-8"),
        salt,
        iterations,
        dklen=32,
    )
    return hmac.compare_digest(actual_digest, expected_digest)
