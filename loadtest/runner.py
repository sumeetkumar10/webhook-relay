"""Runs one scenario once and returns everything that was measured."""

import asyncio
import json
import math
import os
import re
import time
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager, suppress
from dataclasses import asdict, dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from sqlalchemy import text
from sqlalchemy.ext.asyncio import async_sessionmaker

from loadtest.correctness import compare
from loadtest.environment import describe, describe_machine
from loadtest.sampling import Sampler, Scrape, difference
from loadtest.scenarios import (
    HIGH,
    LATE_SECONDS,
    LOW,
    MIDDLE,
    PAYLOAD_BYTES,
    RAMP_RATES,
    Scenario,
)
from loadtest.stack import IMAGES, RunFailedError, Stack, execute, running_stack
from loadtest.statistics import (
    QueueSample,
    distribution,
    falls_behind,
    middle_rate,
    whole_rate,
)
from loadtest.world import DeliveryRow, World, create_world
from webhook_relay.database import Database, close_engine, create_engine

# From here until Locust sends its first request. Starting Locust takes about half of it.
LEAD_SECONDS = 8.0
# Deliveries that are accepted this shortly before a kill may already be affected by it.
CLEAR_OF_KILL_SECONDS = 5.0
OPEN_USERS = 40
# Above these, a run says more about this machine than about the service.
BUSY_MACHINE = 0.90
SHARE_OF_TOOLS = 0.25


@dataclass
class Running:
    stack: Stack
    scenario: Scenario
    world: World
    sampler: Sampler


@asynccontextmanager
async def running_service(scenario: Scenario) -> AsyncIterator[Running]:
    async with running_stack(scenario) as stack:
        await stack.start_service()
        engine = create_engine(await stack.database(), max_connections=2)
        database = Database(async_sessionmaker(engine, expire_on_commit=False), 60)
        world = await create_world(stack, database, scenario)
        sampler = Sampler(database)
        sampler.watch(await stack.containers())
        sampling = asyncio.create_task(sampler.run())
        try:
            yield Running(stack, scenario, world, sampler)
        finally:
            sampling.cancel()
            with suppress(asyncio.CancelledError):
                await sampling
            await close_engine(engine, 5)


async def run_scenario(scenario: Scenario) -> dict[str, Any]:
    """All values that go into the result, except which code and machine it was."""
    kinds: dict[str, Callable[[Scenario], Any]] = {
        "steady": _steady,
        "backlog": _backlog,
        "accept": _accept,
        "ramp": _ramp,
        "locust": _locust_alone,
        "receiver": _receiver_alone,
        "updates": _metric_updates,
    }
    started, used = datetime.now(UTC), time.process_time()
    result: dict[str, Any] = await kinds[scenario.kind](scenario)
    finished = datetime.now(UTC)
    result |= {
        "scenario": asdict(scenario),
        "started_at": started.isoformat(timespec="seconds"),
        "seconds_total": round((finished - started).total_seconds(), 1),
        "runner_cpu_seconds": round(time.process_time() - used, 1),
    }
    result["marks"] = _marks(result)
    return result


# Sending


async def _send(
    running: Running, *, rate: float, seconds: float, prefix: str, users: int = 0
) -> tuple[float, asyncio.Task[dict[str, Any]]]:
    """Start Locust. Returns the time of its first request, and its result."""
    folder = running.stack.folder
    (folder / "sent.json").unlink(missing_ok=True)
    start = time.time() + LEAD_SECONDS
    plan = {
        "api_keys": running.world.api_keys,
        "payload_bytes": PAYLOAD_BYTES,
        "prefix": prefix,
        "start": start,
        "rate": rate,
        "seconds": seconds,
        "open_users": users,
    }
    (folder / "plan.json").write_text(json.dumps(plan))
    await running.stack.start("--no-deps", "--force-recreate", "locust", wait=False)
    running.sampler.watch([await running.stack.container("locust")])
    return start, asyncio.create_task(_sent(running.stack, start + seconds + 60))


async def _sent(stack: Stack, latest: float) -> dict[str, Any]:
    path = stack.folder / "sent.json"
    while not path.exists():
        if time.time() > latest:
            raise RunFailedError("Locust has no result:\n" + await stack.compose("logs", "locust"))
        await asyncio.sleep(0.2)
    found: dict[str, Any] = json.loads(path.read_text())
    return found


def _api(sent: dict[str, Any], start: float, seconds: float) -> dict[str, Any]:
    """Accepted events and response times of the measured part, counted from the planned time."""
    requests = [item for item in sent["requests"] if start <= item[0] < start + seconds]
    accepted = [item for item in requests if item[2] == 202]
    statuses: dict[str, int] = {}
    for item in requests:
        statuses[str(item[2])] = statuses.get(str(item[2]), 0) + 1
    return {
        "accepted_per_second": round(len(accepted) / seconds, 2),
        "statuses": statuses,
        # A request without an answer is slower than every other one.
        "response": distribution(
            item[1] / 1000 if item[2] else None for item in requests
        ).as_json(),
        "planned": sent["planned"],
        "not_sent": sent["not_sent"],
        "longest_delay_ms": sent["longest_delay_ms"],
    }


def _accepted(running: Running, *all_sent: dict[str, Any]) -> tuple[dict[str, list[int]], int]:
    """Every event with a 202, with the endpoints that must get it; and unclear requests."""
    accepted: dict[str, list[int]] = {}
    unanswered = 0
    for sent in all_sent:
        for _, _, status, customer, event in sent["requests"]:
            if status == 202:
                accepted[event] = list(running.world.healthy[customer].values())
            elif status == 0 or status >= 500:
                unanswered += 1
    return accepted, unanswered


# Evaluating


def _durations(rows: list[DeliveryRow]) -> dict[str, Any]:
    """From the rows in Postgres. A delivery that did not succeed counts as not finished."""

    def between(start: datetime | None, end: datetime | None) -> float | None:
        return None if start is None or end is None else (end - start).total_seconds()

    done = {id(row): row.completed_at if row.status == "succeeded" else None for row in rows}
    return {
        "due_to_claimed": distribution(
            between(row.created_at, row.first_claimed) for row in rows
        ).as_json(),
        "claimed_to_recorded": distribution(
            between(row.last_claimed, done[id(row)]) for row in rows
        ).as_json(),
        "accepted_to_succeeded": distribution(
            between(row.created_at, done[id(row)]) for row in rows
        ).as_json(),
    }


def _claims(before: dict[str, Scrape], after: dict[str, Scrape]) -> dict[str, Any] | None:
    """None for the image of main, which has no metrics."""
    counts = difference(before, after, "claim_duration_seconds_count")
    if not counts:
        return None
    seconds = difference(before, after, "claim_duration_seconds_sum")
    return {
        "claims": {name: round(value) for name, value in counts.items()},
        "seconds": {name: round(value, 4) for name, value in seconds.items()},
        "dropped": round(sum(difference(before, after, "results_dropped_total").values())),
        "released": round(sum(difference(before, after, "deliveries_released_total").values())),
        "reclaimed": round(sum(difference(before, after, "leases_reclaimed_total").values())),
    }


async def _finish(
    running: Running,
    start: float,
    end: float,
    before: dict[str, Scrape],
    accepted: dict[str, list[int]],
    unanswered: int,
) -> dict[str, Any]:
    after = await running.sampler.scrape()
    received = await running.stack.received()
    if received["errors"]:
        raise RunFailedError(f"The receiver failed: {received['errors'][:5]}")
    containers = await running.stack.containers()
    version: str | None = await running.world.database.transaction(
        lambda session: session.scalar(text("SHOW server_version"))
    )
    arrivals = [(event, endpoint) for event, endpoint in received["arrivals"]]
    services = ("api", "worker") if running.scenario.workers else ("api",)
    return {
        "environment": await describe(running.stack, containers, version),
        "settings": {name: await running.stack.settings_of(name) for name in services},
        "processes": {"api": 1, "worker": running.scenario.workers},
        "correctness": asdict(compare(accepted, arrivals, unanswered)),
        "claiming": _claims(before, after),
        "resources": running.sampler.resources(start, end),
        "queue": running.sampler.queue_summary(start, end),
    }


def _marks(result: dict[str, Any]) -> list[str]:
    """What a reader must know before trusting the numbers."""
    marks = []
    resources = result.get("resources") or {}
    if resources.get("machine_busy", 0) > BUSY_MACHINE:
        marks.append("machine busy")
    cpu = resources.get("cpu_cores", {})
    tools = cpu.get("locust", 0) + cpu.get("receiver", 0)
    if tools / (os.cpu_count() or 1) > SHARE_OF_TOOLS:
        marks.append("tools use much CPU")
    if (result.get("api") or {}).get("not_sent"):
        marks.append("not all requests were sent")
    if result.get("all_done") is False:
        marks.append("did not finish in time")
    return marks


# The scenarios


async def _steady(scenario: Scenario) -> dict[str, Any]:
    async with running_service(scenario) as running:
        await running.stack.start_workers()
        running.sampler.watch(await running.stack.containers())
        length = scenario.warm_up + scenario.seconds
        begin, sending = await _send(running, rate=scenario.rate, seconds=length, prefix="steady")
        start, end = begin + scenario.warm_up, begin + length
        await asyncio.sleep(max(0.0, start - time.time()))
        before = await running.sampler.scrape()
        killed_at = None
        if scenario.kill_after is not None:
            await asyncio.sleep(max(0.0, start + scenario.kill_after - time.time()))
            killed_at = await _kill_a_worker(running.stack)
        sent = await sending
        last_event = datetime.fromtimestamp(end, UTC)
        all_done = await running.world.wait_until_done(end + scenario.patience - time.time())
        rows = await running.world.deliveries()
        measured = [row for row in rows if start <= row.created_at.timestamp() < end]
        late = last_event + timedelta(seconds=LATE_SECONDS)
        result = await _finish(running, start, end, before, *_accepted(running, sent))
        groups = {"all": measured}
        if scenario.with_slow_and_dead:
            affected = {endpoint for customer in running.world.healthy[:2] for endpoint in customer}
            groups = {
                "same customers": [row for row in measured if row.endpoint_id in affected],
                "other customers": [row for row in measured if row.endpoint_id not in affected],
            }
        if killed_at is not None:
            clear = killed_at - timedelta(seconds=CLEAR_OF_KILL_SECONDS)
            groups = {
                "before the kill": [row for row in measured if row.created_at < clear],
                "after the kill": [row for row in measured if row.created_at >= killed_at],
            }
            result["recovery"] = _recovery(killed_at, await running.world.held_at_kill(killed_at))
        finished = [row.completed_at for row in measured if row.completed_at is not None]
        return result | {
            "api": _api(sent, scenario.warm_up, scenario.seconds),
            "deliveries_per_second": round(
                sum(start <= at.timestamp() < end for at in finished) / scenario.seconds, 2
            ),
            "late": sum(row.completed_at is None or row.completed_at > late for row in measured),
            "all_done": all_done,
            "durations": {name: _durations(group) for name, group in groups.items()},
        }


async def _kill_a_worker(stack: Stack) -> datetime:
    """SIGKILL, so the worker cannot give anything back. Docker does not start it again."""
    worker = await stack.container("worker")
    return await stack.kill(worker)


def _recovery(killed_at: datetime, held: list[datetime | None]) -> dict[str, Any]:
    """Without a held delivery there was nothing to recover, which is not the same as 0 seconds."""
    done = [at for at in held if at is not None]
    seconds = None
    if held and len(done) == len(held):
        seconds = round((max(done) - killed_at).total_seconds(), 2)
    return {"held": len(held), "recovered": len(done), "seconds": seconds}


async def _backlog(scenario: Scenario) -> dict[str, Any]:
    async with running_service(scenario) as running:
        per_endpoint = scenario.backlog // (scenario.customers * scenario.endpoints)
        await running.world.backlog(per_endpoint)
        start = time.time()
        await running.stack.start_workers()
        running.sampler.watch(await running.stack.containers())
        all_done = await running.world.wait_until_done(scenario.patience)
        rows = await running.world.deliveries()
        finished = [row.completed_at for row in rows if row.completed_at is not None]
        claimed = [row.first_claimed for row in rows if row.first_claimed is not None]
        if not finished or not claimed:
            raise RunFailedError("Nothing was delivered:\n" + await running.stack.worker_log())
        begin, end = min(claimed).timestamp(), max(finished).timestamp()
        accepted = running.world.accepted_by_backlog(rows)
        result = await _finish(running, begin, end, {}, accepted, 0)
        durations = _durations(rows)
        # The rest depends on the size of the backlog, which we chose.
        kept = {"all": {"claimed_to_recorded": durations["claimed_to_recorded"]}}
        middle, whole = middle_rate(finished), whole_rate(claimed, finished)
        busy = None
        if (claiming := result["claiming"]) is not None:
            # Only these two held the lock of a customer. See PLAN.md section 11.
            held = claiming["seconds"]["claimed"] + claiming["seconds"]["raced"]
            busy = round(held / (end - begin), 4)
        return result | {
            "deliveries_per_second": round(middle, 2) if middle else None,
            "deliveries_per_second_whole": round(whole, 2) if whole else None,
            "seconds_until_done": round(end - begin, 2),
            "seconds_until_first_claim": round(begin - start, 2),
            "claim_time_share": busy,
            "late": sum(row.status != "succeeded" for row in rows),
            "all_done": all_done,
            "durations": kept,
        }


async def _accept(scenario: Scenario) -> dict[str, Any]:
    """As many events as the API accepts, without workers that compete for the CPU."""
    async with running_service(scenario) as running:
        length = scenario.warm_up + scenario.seconds
        begin, sending = await _send(
            running, rate=0, seconds=length, prefix="accept", users=OPEN_USERS
        )
        start, end = begin + scenario.warm_up, begin + length
        sent = await sending
        # No worker runs, so nothing arrives and nothing can be compared.
        result = await _finish(running, start, end, {}, {}, 0)
        del result["correctness"]
        return result | {"api": _api(sent, scenario.warm_up, scenario.seconds)}


async def _ramp(scenario: Scenario) -> dict[str, Any]:
    steps: list[dict[str, Any]] = []
    async with running_service(scenario) as running:
        await running.stack.start_workers()
        running.sampler.watch(await running.stack.containers())
        all_sent = []
        first = None
        for rate in RAMP_RATES:
            start, sending = await _send(
                running, rate=rate, seconds=scenario.seconds, prefix=f"ramp-{rate}"
            )
            first = first or start
            sent = await sending
            all_sent.append(sent)
            end = start + scenario.seconds
            samples = [
                QueueSample(item.at - start, item.due, item.oldest_age)
                for item in running.sampler.queue
                if start <= item.at <= end
            ]
            api = _api(sent, 0, scenario.seconds)
            failed = sum(count for status, count in api["statuses"].items() if status != "202")
            too_much = falls_behind(samples, scenario.seconds)
            last_third = [item for item in samples if item.at >= scenario.seconds * 2 / 3]
            steps.append(
                {
                    "rate": rate,
                    "api": api,
                    "failed": failed,
                    "falls_behind": too_much,
                    "most_due": max(item.due for item in samples),
                    "oldest_age_at_the_end": round(
                        sum(item.oldest_age for item in last_third) / len(last_third), 2
                    ),
                    "resources": running.sampler.resources(start, end),
                }
            )
            if too_much or failed or sent["not_sent"]:
                break
            await running.world.wait_until_done(10)
        end = time.time()
        await running.world.wait_until_done(scenario.patience)
        result = await _finish(running, first or end, end, {}, *_accepted(running, *all_sent))
    good = [step["rate"] for step in steps if not step["falls_behind"] and not step["failed"]]
    return result | {"steps": steps, "capacity": max(good, default=None)}


async def _locust_alone(scenario: Scenario) -> dict[str, Any]:
    """Against a stub that answers at once: 3, 6 and 12 times the highest rate of the scenarios."""
    steps = []
    async with running_stack(scenario) as stack:
        await stack.start("stub")
        sampler = Sampler(None)
        sampler.watch(await stack.containers())
        sampling = asyncio.create_task(sampler.run())
        running = Running(
            stack, scenario, World(Database(async_sessionmaker()), ["unused"]), sampler
        )
        stack.target = "http://stub:8000"
        for factor in (3, 6, 12):
            rate = factor * max(LOW, MIDDLE, HIGH)
            start, sending = await _send(
                running, rate=rate, seconds=scenario.seconds, prefix=f"alone-{rate}"
            )
            sent = await sending
            steps.append(
                {
                    "rate": rate,
                    "api": _api(sent, 0, scenario.seconds),
                    "resources": sampler.resources(start, start + scenario.seconds),
                }
            )
        sampling.cancel()
        with suppress(asyncio.CancelledError):
            await sampling
        environment = await describe(stack, await stack.containers(), None)
    return {"environment": environment, "steps": steps}


async def _receiver_alone(scenario: Scenario) -> dict[str, Any]:
    async with running_stack(scenario) as stack:
        await stack.start("receiver")
        sampler = Sampler(None)
        sampler.watch(await stack.containers())
        sampling = asyncio.create_task(sampler.run())
        await stack.start("--no-deps", "tls-client", wait=False, LOAD_SECONDS=str(scenario.seconds))
        client = await stack.container("tls-client")
        sampler.watch([client])
        await stack.wait_for_end(client)
        sampling.cancel()
        with suppress(asyncio.CancelledError):
            await sampling
        log = await stack.compose("logs", "--no-log-prefix", "tls-client")
        found = re.search(r"^\{.*\}$", log, re.MULTILINE)
        if found is None:
            raise RunFailedError(f"The TLS client failed:\n{log[-2000:]}")
        measured = json.loads(found[0])
        environment = await describe(stack, await stack.containers(), None)
    seconds = measured["end"] - measured["start"]
    return {
        "environment": environment,
        "requests_per_second": round(measured["requests"] / seconds, 1),
        "resources": sampler.resources(math.floor(measured["start"]), measured["end"]),
    }


# What one successful delivery adds to the work of a worker, and what one scrape costs.
UPDATES = """
import json, time
from datetime import UTC, datetime
from prometheus_client import generate_latest
from webhook_relay.metrics import WorkerMetrics
metrics, now, count = WorkerMetrics(), datetime.now(UTC), 50_000
started = time.perf_counter()
for _ in range(count):
    metrics.claim("claimed", 0.004)
    metrics.waited(now, now)
    metrics.attempt("succeeded", now, now)
    metrics.outcome("succeeded")
    metrics.arrived(now, now)
updated = time.perf_counter()
for _ in range(200):
    generate_latest(metrics.registry)
scraped = time.perf_counter()
print(json.dumps({
    "microseconds_per_delivery": round((updated - started) / count * 1e6, 2),
    "milliseconds_per_scrape": round((scraped - updated) / 200 * 1e3, 3),
}))
"""


async def _metric_updates(scenario: Scenario) -> dict[str, Any]:
    image = IMAGES[scenario.image]
    output = await execute("docker", "run", "--rm", image, "python", "-c", UPDATES)
    (found,) = json.loads(await execute("docker", "image", "inspect", image))
    environment = describe_machine() | {"images": {"worker": {"name": image, "id": found["Id"]}}}
    return {"environment": environment, **json.loads(output)}
