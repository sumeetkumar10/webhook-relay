from datetime import timedelta
from uuid import UUID, uuid4

import httpx
import pytest
from conftest import FixedClock, TestCustomer, register_endpoint, send_event
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from webhook_relay.ids import IdPrefix, format_id, parse_id
from webhook_relay.models import Attempt, Delivery

NOW = FixedClock().now()


@pytest.fixture
async def delivery_id(client: httpx.AsyncClient, customer: TestCustomer) -> str:
    await register_endpoint(client, customer)
    event = (await send_event(client, customer, "key")).json()
    read = await client.get(f"/v1/events/{event['id']}", headers=customer.auth)
    found: str = read.json()["deliveries"][0]["id"]
    return found


def to_uuid(delivery_id: str) -> UUID:
    parsed = parse_id(IdPrefix.DELIVERY, delivery_id)
    assert parsed is not None
    return parsed


async def test_new_delivery(
    client: httpx.AsyncClient, customer: TestCustomer, delivery_id: str
) -> None:
    response = await client.get(f"/v1/deliveries/{delivery_id}", headers=customer.auth)
    assert response.status_code == 200
    body = response.json()
    assert body["event_id"].startswith("evt_")
    assert body["endpoint_id"].startswith("ep_")
    created_at = body["created_at"]
    assert body == {
        "id": delivery_id,
        "event_id": body["event_id"],
        "endpoint_id": body["endpoint_id"],
        "status": "pending",
        "next_attempt_at": created_at,
        "failure_reason": None,
        "created_at": created_at,
        "updated_at": created_at,
        "completed_at": None,
        "attempts": [],
    }


async def test_failed_delivery_with_attempts(
    client: httpx.AsyncClient,
    customer: TestCustomer,
    delivery_id: str,
    sessions: async_sessionmaker[AsyncSession],
) -> None:
    later = NOW + timedelta(seconds=1)
    async with sessions.begin() as session:
        row = (
            await session.scalars(select(Delivery).where(Delivery.id == to_uuid(delivery_id)))
        ).one()
        row.status, row.failure_reason = "failed", "attempts_exhausted"
        row.next_attempt_at, row.completed_at, row.updated_at = None, later, later
        row.attempts_total = row.attempts_in_budget = 2
        session.add(
            Attempt(
                id=uuid4(),
                delivery_id=row.id,
                attempt_number=2,
                outcome="failed",
                status_code=503,
                error_type="http_status",
                duration_ms=12,
                started_at=NOW,
                finished_at=later,
            )
        )
        session.add(
            Attempt(
                id=uuid4(),
                delivery_id=row.id,
                attempt_number=1,
                outcome="crashed",
                error_type="worker_crash",
                started_at=NOW,
                finished_at=NOW,
            )
        )
    body = (await client.get(f"/v1/deliveries/{delivery_id}", headers=customer.auth)).json()
    now_text, later_text = "2026-01-02T03:04:05Z", "2026-01-02T03:04:06Z"
    assert (body["status"], body["failure_reason"]) == ("failed", "attempts_exhausted")
    assert (body["next_attempt_at"], body["completed_at"]) == (None, later_text)
    assert body["attempts"] == [
        {
            "number": 1,
            "outcome": "crashed",
            "status_code": None,
            "error_type": "worker_crash",
            "duration_ms": None,
            "started_at": now_text,
            "finished_at": now_text,
        },
        {
            "number": 2,
            "outcome": "failed",
            "status_code": 503,
            "error_type": "http_status",
            "duration_ms": 12,
            "started_at": now_text,
            "finished_at": later_text,
        },
    ]


async def test_unknown_malformed_and_foreign_deliveries_look_the_same(
    client: httpx.AsyncClient, other_customer: TestCustomer, delivery_id: str
) -> None:
    unknown = format_id(IdPrefix.DELIVERY, uuid4())
    responses = [
        await client.get(f"/v1/deliveries/{value}", headers=other_customer.auth)
        for value in (delivery_id, unknown, "dlv_x", delivery_id.replace("dlv", "evt"))
    ]
    assert {response.status_code for response in responses} == {404}
    assert {response.text for response in responses} == {
        '{"error":{"code":"not_found","message":"Delivery not found"}}'
    }


async def test_reading_needs_a_key(client: httpx.AsyncClient, delivery_id: str) -> None:
    assert (await client.get(f"/v1/deliveries/{delivery_id}")).status_code == 401
