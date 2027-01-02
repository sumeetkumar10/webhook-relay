"""Starts requests at fixed times, whatever the answers do.

Ordinary load test users wait for an answer before they send again, so a slow API would lower the
load without anyone noticing. This file must not import Locust, so that it can be tested normally.
"""

from collections.abc import Callable
from dataclasses import dataclass


@dataclass
class Sending:
    planned: int = 0
    # Too many requests were open at the planned time, so these were never sent.
    not_sent: int = 0
    longest_delay: float = 0.0


def send_on_schedule(
    *,
    start: float,
    rate: float,
    seconds: float,
    most_open: int,
    now: Callable[[], float],
    sleep: Callable[[float], None],
    open_requests: Callable[[], int],
    send: Callable[[int, float], None],
) -> Sending:
    """Call send(number, planned time) at every planned time. It must start the request and return.

    A late request is still sent, and its response time counts from the planned time.
    """
    sending = Sending(planned=round(rate * seconds))
    for number in range(sending.planned):
        planned = start + number / rate
        wait = planned - now()
        if wait > 0:
            sleep(wait)
        sending.longest_delay = max(sending.longest_delay, now() - planned)
        if open_requests() >= most_open:
            sending.not_sent += 1
        else:
            send(number, planned)
    return sending
