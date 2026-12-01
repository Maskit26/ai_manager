from __future__ import annotations

import base64
import binascii
import hashlib
import os

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from ai_seller_core.core.config import get_settings

_NONCE_LENGTH = 12


class SecretEncryptionNotConfigured(RuntimeError):
    pass


class SecretDecryptionError(RuntimeError):
    pass


def _encryption_key() -> bytes:
    secret = get_settings().secret_encryption_key
    if secret is None:
        raise SecretEncryptionNotConfigured(
            "SECRET_ENCRYPTION_KEY is required to store MAX credentials"
        )
    return hashlib.sha256(secret.get_secret_value().encode("utf-8")).digest()


def encrypt_secret(value: str, *, context: str) -> str:
    nonce = os.urandom(_NONCE_LENGTH)
    encrypted_value = AESGCM(_encryption_key()).encrypt(
        nonce,
        value.encode("utf-8"),
        context.encode("utf-8"),
    )
    encoded_value = base64.urlsafe_b64encode(nonce + encrypted_value)
    return f"v1.{encoded_value.decode('ascii').rstrip('=')}"


def decrypt_secret(value: str, *, context: str) -> str:
    version, separator, encoded_value = value.partition(".")
    if not separator or version != "v1":
        raise SecretDecryptionError("Unsupported encrypted secret format")

    padded_value = encoded_value + "=" * (-len(encoded_value) % 4)
    try:
        payload = base64.b64decode(
            padded_value,
            altchars=b"-_",
            validate=True,
        )
    except (ValueError, binascii.Error) as exc:
        raise SecretDecryptionError("Invalid encrypted secret encoding") from exc

    if len(payload) <= _NONCE_LENGTH:
        raise SecretDecryptionError("Invalid encrypted secret payload")

    nonce = payload[:_NONCE_LENGTH]
    ciphertext = payload[_NONCE_LENGTH:]
    try:
        plaintext = AESGCM(_encryption_key()).decrypt(
            nonce,
            ciphertext,
            context.encode("utf-8"),
        )
        return plaintext.decode("utf-8")
    except (InvalidTag, UnicodeDecodeError) as exc:
        raise SecretDecryptionError("Unable to decrypt stored secret") from exc
