"""A small webhook receiver for demos and tests. Not for production.

It uses only the standard library and nothing from webhook_relay, so its signature check is
independent. The check follows the Standard Webhooks specification:
https://github.com/standard-webhooks/standard-webhooks/blob/main/spec/standard-webhooks.md
"""

import argparse
import base64
import binascii
import hashlib
import hmac
import os
import sys
import threading
import time
from email.message import Message
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

SECRET_VARIABLE = "RECEIVER_SECRET"
SECRET_PREFIX = "whsec_"
MAX_AGE_SECONDS = 300
MAX_BODY_BYTES = 1024 * 1024


def verify(secret: bytes, headers: Message, body: bytes, now: float) -> str | None:
    """Return what is wrong with the request, or None if it is genuine."""
    message_id = headers.get("webhook-id", "")
    timestamp = headers.get("webhook-timestamp", "")
    signatures = headers.get("webhook-signature", "").split(" ")
    if not message_id or not timestamp.isdecimal():
        return "headers are missing"
    if abs(now - int(timestamp)) > MAX_AGE_SECONDS:
        return "the timestamp is too old or in the future"
    signed = message_id.encode() + b"." + timestamp.encode() + b"." + body
    digest = hmac.new(secret, signed, hashlib.sha256).digest()
    expected = "v1," + base64.b64encode(digest).decode()
    if not any(hmac.compare_digest(expected.encode(), given.encode()) for given in signatures):
        return "the signature is wrong"
    return None


class Receiver(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(
        self, address: tuple[str, int], secret: bytes, delay_seconds: float, status: int
    ) -> None:
        super().__init__(address, Handler)
        self.secret = secret
        self.delay_seconds = delay_seconds
        self.status = status
        self.seen: set[str] = set()
        self.lock = threading.Lock()


class Handler(BaseHTTPRequestHandler):
    server: Receiver

    def do_POST(self) -> None:
        length = self.headers.get("content-length", "")
        if not length.isdecimal() or int(length) > MAX_BODY_BYTES:
            self._answer(400)
            return
        body = self.rfile.read(int(length))
        problem = verify(self.server.secret, self.headers, body, time.time())
        if problem is not None:
            print(f"refused: {problem}", flush=True)
            self._answer(400)
            return
        message_id = self.headers["webhook-id"]
        status = self.server.status
        if not 200 <= status <= 299:
            # Not remembered, because a receiver that fails has not done its work.
            print(f"verified: {message_id}, {len(body)} bytes, answering {status}", flush=True)
            self._answer(status)
            return
        with self.server.lock:
            repeated = message_id in self.server.seen
            self.server.seen.add(message_id)
        # A real receiver would do its work only the first time.
        kind = "duplicate" if repeated else "new"
        print(f"verified: {message_id}, {len(body)} bytes, {kind}", flush=True)
        time.sleep(self.server.delay_seconds)
        self._answer(status)

    def _answer(self, status: int) -> None:
        self.send_response(status)
        self.send_header("Content-Length", "0")
        self.end_headers()

    def log_message(self, format: str, *args: object) -> None:
        """No access log. The lines above say more."""


def read_secret() -> bytes:
    text = os.environ.get(SECRET_VARIABLE, "")  # noqa: TID251 - not part of the service
    try:
        secret = base64.b64decode(text.removeprefix(SECRET_PREFIX), validate=True)
    except binascii.Error:
        secret = b""
    if not text.startswith(SECRET_PREFIX) or not secret:
        sys.exit(f"Set {SECRET_VARIABLE} to the signing secret of the endpoint, {SECRET_PREFIX}...")
    return secret


def main() -> None:
    parser = argparse.ArgumentParser(description="Verifies webhooks and prints their ids.")
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8080)
    parser.add_argument("--delay", type=float, default=0, metavar="SECONDS", help="answer slowly")
    parser.add_argument("--status", type=int, default=204, help="answer, such as 500 to fail")
    arguments = parser.parse_args()
    receiver = Receiver(
        (arguments.host, arguments.port), read_secret(), arguments.delay, arguments.status
    )
    print(f"listening on port {receiver.server_address[1]}", flush=True)
    receiver.serve_forever()


if __name__ == "__main__":
    main()
