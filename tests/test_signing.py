import base64
import shutil
import subprocess
from datetime import UTC, datetime, timedelta

import pytest

from webhook_relay.signing import sign

# From the tests of the Python library in github.com/standard-webhooks/standard-webhooks.
SECRET = base64.b64decode("MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw")
MESSAGE_ID = "msg_p5jXN8AQM9LWM0D4loKWxJek"
TIME = datetime.fromtimestamp(1614265330, tz=UTC)


def test_published_example() -> None:
    assert sign(SECRET, MESSAGE_ID, TIME, b'{"test": 2432232314}') == {
        "webhook-id": MESSAGE_ID,
        "webhook-timestamp": "1614265330",
        "webhook-signature": "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE=",
    }


@pytest.mark.parametrize(
    "payload", [b'{ "a" :1.0,\n"a":1e2}', '{"name":"Zoë \N{SNOWMAN}"}'.encode(), b'"\\u00e9"', b"0"]
)
def test_openssl_agrees_about_the_exact_bytes(payload: bytes) -> None:
    openssl = shutil.which("openssl")
    if openssl is None:
        pytest.skip("openssl is not installed")
    headers = sign(SECRET, MESSAGE_ID, TIME, payload)
    signature = subprocess.run(
        [
            *(openssl, "dgst", "-binary", "-sha256"),
            *("-mac", "HMAC", "-macopt", f"hexkey:{SECRET.hex()}"),
        ],
        input=f"{MESSAGE_ID}.1614265330.".encode() + payload,
        capture_output=True,
        check=True,
    ).stdout
    assert headers["webhook-signature"] == "v1," + base64.b64encode(signature).decode()


def test_time_changes_the_signature_but_not_the_id() -> None:
    first = sign(SECRET, MESSAGE_ID, TIME, b"{}")
    # Fractions of a second are cut off, never rounded into the future.
    assert sign(SECRET, MESSAGE_ID, TIME + timedelta(milliseconds=999), b"{}") == first
    second = sign(SECRET, MESSAGE_ID, TIME + timedelta(seconds=1), b"{}")
    assert second["webhook-id"] == first["webhook-id"]
    assert second["webhook-timestamp"] == "1614265331"
    assert second["webhook-signature"] != first["webhook-signature"]
