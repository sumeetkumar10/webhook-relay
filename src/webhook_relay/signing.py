"""Signs webhooks as described by Standard Webhooks, symmetric scheme."""

import base64
import hashlib
import hmac
from datetime import datetime


def sign(secret: bytes, message_id: str, now: datetime, payload: bytes) -> dict[str, str]:
    """The headers that let a receiver verify the exact payload bytes."""
    timestamp = str(int(now.timestamp()))
    signed_content = b".".join((message_id.encode("ascii"), timestamp.encode("ascii"), payload))
    signature = hmac.new(secret, signed_content, hashlib.sha256).digest()
    return {
        "webhook-id": message_id,
        "webhook-timestamp": timestamp,
        "webhook-signature": "v1," + base64.b64encode(signature).decode("ascii"),
    }
