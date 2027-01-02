"""The load generator. Runs only inside its container, see compose.load.yaml.

One Locust user starts every request at its planned time. Importing this file replaces the sockets
of the process with those of gevent, so no test and no other part of the load test may import it.
"""

import json
import os
import time
from pathlib import Path

import gevent
from gevent.pool import Group
from locust import FastHttpUser, task

from loadtest.schedule import Sending, send_on_schedule

FOLDER = Path(os.environ.get("LOADTEST_FOLDER", "/load"))  # noqa: TID251 - not part of the service
MOST_OPEN = 200


class Sender(FastHttpUser):
    concurrency = MOST_OPEN + 10
    connection_timeout = 5
    network_timeout = 15

    @task
    def send_events(self) -> None:
        plan = json.loads((FOLDER / "plan.json").read_text())
        self.keys: list[str] = plan["api_keys"]
        self.body = json.dumps({"type": "load.test", "data": "x" * (plan["payload_bytes"] - 32)})
        self.prefix: str = plan["prefix"]
        # Seconds after the start, milliseconds, status (0 without an answer), customer, event id.
        self.requests: list[tuple[float, float, int, int, str]] = []
        self.begin: float = plan["start"]
        sending = self._closed(plan) if plan["open_users"] else self._on_schedule(plan)
        used = time.process_time()
        result = {
            "planned": sending.planned,
            "not_sent": sending.not_sent,
            "longest_delay_ms": round(sending.longest_delay * 1000, 1),
            "cpu_seconds": used,
            "requests": self.requests,
        }
        partial = FOLDER / "sent.json.partial"
        partial.write_text(json.dumps(result))
        partial.rename(FOLDER / "sent.json")
        self.environment.runner.quit()

    def _on_schedule(self, plan: dict[str, float]) -> Sending:
        group = Group()
        sending = send_on_schedule(
            start=self.begin,
            rate=plan["rate"],
            seconds=plan["seconds"],
            most_open=MOST_OPEN,
            now=time.time,
            sleep=gevent.sleep,
            open_requests=lambda: len(group),
            send=lambda number, planned: group.start(gevent.Greenlet(self._send, number, planned)),
        )
        group.join()
        return sending

    def _closed(self, plan: dict[str, float]) -> Sending:
        """As many requests as the API answers: each user sends again after its answer."""
        users = int(plan["open_users"])
        end = self.begin + plan["seconds"]
        gevent.sleep(max(0.0, self.begin - time.time()))

        def work(user: int) -> None:
            number = user
            while (now := time.time()) < end:
                self._send(number, now)
                number += users

        gevent.joinall([gevent.spawn(work, user) for user in range(users)])
        return Sending(planned=len(self.requests))

    def _send(self, number: int, planned: float) -> None:
        customer = number % len(self.keys)
        headers = {
            "Authorization": f"Bearer {self.keys[customer]}",
            "Idempotency-Key": f"{self.prefix}-{number}",
            "Content-Type": "application/json",
        }
        event = ""
        with self.client.post(
            "/v1/events", data=self.body, headers=headers, name="/v1/events", catch_response=True
        ) as response:
            status = response.status_code or 0
            if status == 202:
                event = response.json()["id"]
                response.success()
        took = (time.time() - planned) * 1000
        self.requests.append(
            (round(planned - self.begin, 3), round(took, 1), status, customer, event)
        )
