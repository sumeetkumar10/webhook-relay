"""Measures the receiver alone: as many requests as possible, each on a new TLS connection.

This client uses about as much CPU time as the receiver does. If it is the slower one, the result is
only a lower bound for the receiver. The CPU times of both containers tell.
"""

import asyncio
import json
import ssl
import sys
import time

REQUEST = (
    b"POST /d0/0 HTTP/1.1\r\nHost: receiver\r\nwebhook-id: control\r\nContent-Length: 1024\r\n\r\n"
    + b"x" * 1024
)


async def work(tls: ssl.SSLContext, end: float, done: list[float]) -> None:
    while time.time() < end:
        reader, writer = await asyncio.open_connection("receiver", 8443, ssl=tls)
        writer.write(REQUEST)
        answer = await reader.read()
        assert answer.startswith(b"HTTP/1.1 204")
        done.append(time.time())
        writer.close()


async def main(ca_file: str, seconds: float, connections: int) -> None:
    tls = ssl.create_default_context(cafile=ca_file)
    done: list[float] = []
    start = time.time()
    await asyncio.gather(*(work(tls, start + seconds, done) for _ in range(connections)))
    print(json.dumps({"start": start, "end": max(done), "requests": len(done)}), flush=True)


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1], float(sys.argv[2]), int(sys.argv[3])))
