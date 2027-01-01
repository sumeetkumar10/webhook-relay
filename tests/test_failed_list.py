"""The failed list, and paging through it and through endpoints while rows change."""

from collections.abc import AsyncIterator
from datetime import timedelta
from uuid import UUID, uuid4

import httpx
import pytest
from conftest import TestCustomer, create_customer
from service_world import Service, ids_of, running_service
from sqlalchemy import update

from webhook_relay.api.paging import CursorScope, ListName
from webhook_relay.ids import IdPrefix, format_id
from webhook_relay.models import Delivery
from webhook_relay.repositories.position import Position
from webhook_relay.settings import DatabaseSettings


@pytest.fixture
async def service(own_database: DatabaseSettings) -> AsyncIterator[Service]:
    async with running_service(own_database, max_active_endpoints=100) as service:
        yield service


async def get(
    service: Service, query: str = "", customer: TestCustomer | None = None
) -> httpx.Response:
    return await service.client.get(
        f"/v1/deliveries?status=failed{query}", headers=(customer or service.customer).auth
    )


def code(response: httpx.Response) -> tuple[int, str]:
    return response.status_code, response.json()["error"]["code"]


def ids(response: httpx.Response) -> list[UUID]:
    assert response.status_code == 200
    return ids_of(response.json()["deliveries"], IdPrefix.DELIVERY)


async def test_shape_and_order(service: Service) -> None:
    endpoint_id = await service.endpoint()
    assert (await get(service)).json() == {"deliveries": [], "next_cursor": None}
    old, new = await service.failed(endpoint_id, 2, "gone")
    await service.world.deliveries(endpoint_id)  # still waiting
    response = await get(service)
    assert ids(response) == [new, old]
    assert response.json()["next_cursor"] is None
    row = await service.world.delivery(new)
    assert row.completed_at is not None
    now = service.clock.now().isoformat().replace("+00:00", "Z")
    assert response.json()["deliveries"][0] == {
        "id": format_id(IdPrefix.DELIVERY, new),
        "event_id": format_id(IdPrefix.EVENT, row.event_id),
        "endpoint_id": format_id(IdPrefix.ENDPOINT, endpoint_id),
        "status": "failed",
        "failure_reason": "gone",
        "next_attempt_at": None,
        "created_at": now,
        "updated_at": now,
        "completed_at": row.completed_at.isoformat().replace("+00:00", "Z"),
    }


async def set_times(service: Service, delivery_ids: list[UUID], *seconds: float) -> None:
    """Give all of them the same time, or each its own."""
    async with service.world.sessions.begin() as session:
        for number, delivery_id in enumerate(delivery_ids):
            offset = seconds[number % len(seconds)]
            await session.execute(
                update(Delivery)
                .where(Delivery.id == delivery_id)
                .values(completed_at=service.clock.now() + timedelta(seconds=offset))
            )


@pytest.mark.parametrize("limit", [1, 2, 7, 21, 100])
async def test_all_pages_together_hold_everything_once(service: Service, limit: int) -> None:
    """Most of them have the same time, as after a disable. The id decides between them."""
    failed = await service.failed(await service.endpoint(), 21)
    await set_times(service, failed, 0, 0, 0, 0, 1)
    listed = await service.list_failed(limit)
    assert sorted(listed) == sorted(failed)
    rows = [await service.world.delivery(item) for item in listed]
    places = [(row.completed_at, row.id) for row in rows]
    assert places == sorted(places, key=lambda place: (str(place[0]), place[1]), reverse=True)


async def test_default_page(service: Service) -> None:
    await service.failed(await service.endpoint(), 51)
    first = await get(service)
    assert len(ids(first)) == 50
    second = await get(service, f"&cursor={first.json()['next_cursor']}")
    assert (len(ids(second)), second.json()["next_cursor"]) == (1, None)


async def test_pages_stay_stable_while_rows_change(service: Service) -> None:
    """Between two pages, rows of both and the last one seen are replayed, and new ones fail.

    Every row that stays failed the whole time appears exactly once.
    """
    endpoint_id = await service.endpoint()
    failed = await service.failed(endpoint_id, 12)
    await set_times(service, failed, 0)
    failed.sort(reverse=True)  # as they are listed
    first = await get(service, "&limit=4")
    assert ids(first) == failed[:4]

    seen, last_seen, unseen = failed[1], failed[3], failed[6]
    for item in (seen, last_seen, unseen):
        assert (await service.replay(item)).status_code == 202
    service.clock.advance(5)
    await service.failed(endpoint_id, 3)
    # One that was seen fails again and moves to the front.
    async with service.world.sessions.begin() as session:
        await session.execute(
            update(Delivery)
            .where(Delivery.id == seen)
            .values(
                status="failed",
                failure_reason="gone",
                next_attempt_at=None,
                completed_at=service.clock.now(),
            )
        )
    second = await get(service, f"&limit=4&cursor={first.json()['next_cursor']}")
    assert ids(second) == [item for item in failed[4:] if item != unseen][:4]
    third = await get(service, f"&limit=100&cursor={second.json()['next_cursor']}")
    assert ids(third) == failed[9:]
    # The next listing has the new ones, and everything else that is failed.
    assert len(await service.list_failed()) == 12 - 3 + 3 + 1


async def test_endpoint_filter(service: Service) -> None:
    first, second = await service.endpoint(), await service.endpoint()
    mine = await service.failed(first, 5)
    await service.failed(second, 5)
    endpoint = format_id(IdPrefix.ENDPOINT, first)
    assert await service.list_failed(2, endpoint_id=endpoint) == mine[::-1]
    # A cursor belongs to its filter.
    page = await get(service, f"&limit=2&endpoint_id={endpoint}")
    cursor = page.json()["next_cursor"]
    other = format_id(IdPrefix.ENDPOINT, second)
    assert code(await get(service, f"&cursor={cursor}")) == (400, "invalid_cursor")
    assert code(await get(service, f"&cursor={cursor}&endpoint_id={other}")) == (
        400,
        "invalid_cursor",
    )
    unknown = format_id(IdPrefix.ENDPOINT, uuid4())
    assert code(await get(service, f"&endpoint_id={unknown}")) == (404, "not_found")


async def test_other_customers_stay_invisible(service: Service) -> None:
    """Also with a cursor that a stranger forged for their own scope, pointing anywhere."""
    endpoint_id = await service.endpoint()
    await service.failed(endpoint_id, 5)
    stranger = await create_customer(service.world.sessions)
    (theirs,) = await service.failed(await service.world.endpoint(stranger.id))
    assert ids(await get(service, "", stranger)) == [theirs]
    page = await get(service, "&limit=2")
    cursor = page.json()["next_cursor"]
    assert code(await get(service, f"&cursor={cursor}", stranger)) == (400, "invalid_cursor")
    endpoint = format_id(IdPrefix.ENDPOINT, endpoint_id)
    assert code(await get(service, f"&endpoint_id={endpoint}", stranger)) == (404, "not_found")

    future = Position(service.clock.now() + timedelta(days=9000), UUID(int=2**128 - 1))
    forged = CursorScope(ListName.FAILED_DELIVERIES, stranger.id).encode(future)
    assert ids(await get(service, f"&cursor={forged}", stranger)) == [theirs]
    past = Position(service.clock.now() - timedelta(days=700_000), UUID(int=0))
    forged = CursorScope(ListName.ENDPOINTS, stranger.id).encode(past)
    listed = await service.client.get(f"/v1/endpoints?cursor={forged}", headers=stranger.auth)
    assert [item["id"] for item in listed.json()["endpoints"]] == [
        format_id(IdPrefix.ENDPOINT, (await service.world.delivery(theirs)).endpoint_id)
    ]


@pytest.mark.parametrize(
    "query",
    [
        "",
        "status=",
        "status=pending",
        "status=FAILED",
        "status=failed&status=failed",
        "status=failed&limit=0",
        "status=failed&limit=101",
        "status=failed&limit=-1",
        "status=failed&limit=1.5",
        "status=failed&limit=",
        "status=failed&limit=9999999999",
        "status=failed&limit=%D9%A5",
        "status=failed&endpoint_id=",
        "status=failed&endpoint_id=evt_00000000000000000000000000000000",
        "status=failed&endpoint=ep_00000000000000000000000000000000",
        "status=failed&cursor=a&cursor=a",
        "status=failed&secret-marker=1",
    ],
)
async def test_bad_parameters(service: Service, query: str) -> None:
    response = await service.client.get(f"/v1/deliveries?{query}", headers=service.customer.auth)
    assert code(response) == (400, "invalid_parameter")
    assert "marker" not in response.text


@pytest.mark.parametrize("cursor", ["", "x", "A" * 44, "%00", "A" * 5000])
async def test_broken_cursors(service: Service, cursor: str) -> None:
    assert code(await get(service, f"&cursor={cursor}")) == (400, "invalid_cursor")
    listed = await service.client.get(
        f"/v1/endpoints?cursor={cursor}", headers=service.customer.auth
    )
    assert code(listed) == (400, "invalid_cursor")


async def test_endpoints_are_listed_in_bounded_pages(service: Service) -> None:
    """120 disabled ones, all created at the same time, and new ones while the client reads."""
    created = [await service.endpoint("disabled") for _ in range(120)]
    pages: list[list[UUID]] = []
    query = ""
    while True:
        response = await service.client.get(f"/v1/endpoints{query}", headers=service.customer.auth)
        pages.append(ids_of(response.json()["endpoints"], IdPrefix.ENDPOINT))
        if response.json()["next_cursor"] is None:
            break
        if len(pages) == 1:
            service.clock.advance(1)
            created.append(await service.endpoint())
        query = f"?cursor={response.json()['next_cursor']}"
    assert [len(page) for page in pages] == [50, 50, 21]
    assert [item for page in pages for item in page] == [*sorted(created[:120]), created[120]]
    for bad in ("limit=0", "limit=101", "status=active", "limit=1&limit=1"):
        response = await service.client.get(f"/v1/endpoints?{bad}", headers=service.customer.auth)
        assert code(response) == (400, "invalid_parameter")
