import base64
from uuid import uuid4

import pytest

from webhook_relay.crypto import (
    EncryptedSecret,
    SecretCipher,
    format_signing_secret,
    generate_signing_secret,
)
from webhook_relay.errors import SecretDecryptionError, UnknownEncryptionKeyError

KEY = bytes(range(32))
OTHER_KEY = bytes(range(1, 33))


def test_round_trip() -> None:
    cipher, endpoint_id, secret = SecretCipher(KEY), uuid4(), generate_signing_secret()
    encrypted = cipher.encrypt(secret, endpoint_id)
    assert secret not in encrypted.ciphertext
    assert cipher.decrypt(encrypted, endpoint_id) == secret


def test_same_secret_encrypts_differently_each_time() -> None:
    cipher, endpoint_id = SecretCipher(KEY), uuid4()
    first, second = (cipher.encrypt(b"s" * 32, endpoint_id) for _ in range(2))
    assert first.ciphertext != second.ciphertext


def test_ciphertext_of_another_endpoint_fails() -> None:
    cipher = SecretCipher(KEY)
    encrypted = cipher.encrypt(b"s" * 32, uuid4())
    with pytest.raises(SecretDecryptionError):
        cipher.decrypt(encrypted, uuid4())


def test_wrong_key_fails_even_with_a_matching_key_id() -> None:
    endpoint_id, other = uuid4(), SecretCipher(OTHER_KEY)
    encrypted = SecretCipher(KEY).encrypt(b"s" * 32, endpoint_id)
    relabelled = EncryptedSecret(encrypted.ciphertext, other.key_id)
    with pytest.raises(SecretDecryptionError) as caught:
        other.decrypt(relabelled, endpoint_id)
    assert not isinstance(caught.value, UnknownEncryptionKeyError)


@pytest.mark.parametrize("damage", ["changed", "short", "empty"])
def test_damaged_ciphertext_fails(damage: str) -> None:
    cipher, endpoint_id = SecretCipher(KEY), uuid4()
    good = cipher.encrypt(b"s" * 32, endpoint_id)
    changed = good.ciphertext[:-1] + bytes([good.ciphertext[-1] ^ 1])
    bad = {"changed": changed, "short": good.ciphertext[:10], "empty": b""}[damage]
    with pytest.raises(SecretDecryptionError):
        cipher.decrypt(EncryptedSecret(bad, good.key_id), endpoint_id)


def test_unknown_key_id_gives_a_clear_error_without_secrets() -> None:
    endpoint_id = uuid4()
    encrypted = SecretCipher(KEY).encrypt(b"s" * 32, endpoint_id)
    with pytest.raises(UnknownEncryptionKeyError) as caught:
        SecretCipher(OTHER_KEY).decrypt(encrypted, endpoint_id)
    message = str(caught.value)
    assert message == "The signing secret was encrypted with a key that is not configured"


def test_key_id_is_stable_and_not_a_part_of_the_key() -> None:
    key_id = SecretCipher(KEY).key_id
    # A fixed value: if it changed, stored secrets could not be matched to their key any more.
    assert key_id == "b2b7463b95159817"
    assert key_id != SecretCipher(OTHER_KEY).key_id
    assert key_id not in KEY.hex()


def test_signing_secret_format() -> None:
    secret = generate_signing_secret()
    text = format_signing_secret(secret)
    assert len(secret) == 32
    assert text.startswith("whsec_")
    assert base64.b64decode(text.removeprefix("whsec_"), validate=True) == secret
