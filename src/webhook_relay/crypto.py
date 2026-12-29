"""Creates signing secrets and encrypts them for storage."""

import base64
import hashlib
import hmac
import secrets
from dataclasses import dataclass, field
from uuid import UUID

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM

from webhook_relay.errors import SecretDecryptionError, UnknownEncryptionKeyError

SIGNING_SECRET_BYTES = 32
NONCE_BYTES = 12
KEY_ID_LABEL = b"webhook-relay secret_key_id v1"
KEY_ID_LENGTH = 16


@dataclass(frozen=True)
class EncryptedSecret:
    ciphertext: bytes = field(repr=False)
    key_id: str


def generate_signing_secret() -> bytes:
    return secrets.token_bytes(SIGNING_SECRET_BYTES)


def format_signing_secret(secret: bytes) -> str:
    """The form that Standard Webhooks libraries expect."""
    return "whsec_" + base64.b64encode(secret).decode("ascii")


class SecretCipher:
    """AES-256-GCM. The endpoint id is bound in, so a ciphertext works only in its own row."""

    def __init__(self, key: bytes) -> None:
        self._aead = AESGCM(key)
        # One-way, so that the stored id tells nothing about the key.
        self.key_id = hmac.new(key, KEY_ID_LABEL, hashlib.sha256).hexdigest()[:KEY_ID_LENGTH]

    def encrypt(self, secret: bytes, endpoint_id: UUID) -> EncryptedSecret:
        nonce = secrets.token_bytes(NONCE_BYTES)
        ciphertext = nonce + self._aead.encrypt(nonce, secret, endpoint_id.bytes)
        return EncryptedSecret(ciphertext=ciphertext, key_id=self.key_id)

    def decrypt(self, encrypted: EncryptedSecret, endpoint_id: UUID) -> bytes:
        if encrypted.key_id != self.key_id:
            raise UnknownEncryptionKeyError(
                "The signing secret was encrypted with a key that is not configured"
            )
        nonce, ciphertext = encrypted.ciphertext[:NONCE_BYTES], encrypted.ciphertext[NONCE_BYTES:]
        try:
            return self._aead.decrypt(nonce, ciphertext, endpoint_id.bytes)
        except (InvalidTag, ValueError):
            raise SecretDecryptionError("The signing secret cannot be decrypted") from None
