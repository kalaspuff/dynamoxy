from __future__ import annotations

import asyncio
from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest

import dynamoxy
from app.trips import (
    Recorded,
    TripConflictError,
    driver_trips,
    get_trip,
    long_trips,
    record_trip,
    vehicle_trips,
)
from app.vehicles import VehicleNotFoundError
from dynamoxy import testing
from tests.support import ORG, VIN, at, load, old_day, old_trip, old_vehicle, stored

VEHICLE = (f"ORG#{ORG}", f"VEH#{VIN}")
TRIP = (f"VEH#{VIN}", "TRIP#2026-11-03T07:15:00Z#t-81f2")
DAY = (f"VEH#{VIN}", "DAY#2026-11-03")


async def record(
    client: dynamoxy.Client,
    trip_id: str = "t-81f2",
    start: datetime | None = None,
    km: str = "41.7",
    driver: str = "d-17",
) -> Recorded:
    return await record_trip(
        client, ORG, VIN, start=start or at(3), trip_id=trip_id, km=Decimal(km), driver=driver
    )


def totals(client: dynamoxy.Client) -> tuple[Decimal, Decimal, int]:
    items = stored(client)
    return items[VEHICLE]["odo"], items[DAY]["km"], items[DAY]["trips"]


ONCE = (Decimal("120375.7"), Decimal("41.7"), 1)


async def test_record_writes_the_old_layout(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    assert await record(client) is Recorded.NEW
    assert stored(client) == {
        VEHICLE: old_vehicle() | {"odo": Decimal("120375.7")},
        TRIP: old_trip("2026-11-03T07:15:00Z", "t-81f2"),
        DAY: old_day("2026-11-03", "41.7", 1),
    }


async def test_record_adds_to_a_summary_of_the_old_service(client: dynamoxy.Client) -> None:
    load(client, old_vehicle(), old_day("2026-11-03", "212.4", 6))
    await record(client)
    assert totals(client)[1:] == (Decimal("254.1"), 7)


async def test_a_trip_sent_again_counts_once(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    await record(client)
    # Also with fractions of a second, which the stored form does not have.
    assert await record(client, start=at(3) + timedelta(milliseconds=300)) is Recorded.DUPLICATE
    assert totals(client) == ONCE


async def test_the_day_and_key_are_in_utc(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    await record(client, start=datetime.fromisoformat("2026-11-04T01:00:00+02:00"))
    assert (f"VEH#{VIN}", "TRIP#2026-11-03T23:00:00Z#t-81f2") in stored(client)
    assert DAY in stored(client)


async def test_copies_sent_at_once_count_once(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    testing.inject_fault(client, operation="TransactWriteItems", latency=0.01, times=None)
    results = await asyncio.gather(*(record(client) for _ in range(5)))
    assert sorted(r.value for r in results) == ["duplicate"] * 4 + ["new"]
    assert totals(client) == ONCE


async def test_a_lost_response_counts_once(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
    assert await record(client) is Recorded.NEW
    assert totals(client) == ONCE


async def test_an_unknown_outcome_is_settled_by_reading_the_trip(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
    throttled = testing.inject_fault(
        client, operation="TransactWriteItems", error="throttling", times=3
    )
    assert await record(client) is Recorded.NEW
    assert throttled.triggered == 3
    assert totals(client) == ONCE


async def test_different_trips_at_once_all_count(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    testing.inject_fault(client, operation="TransactWriteItems", latency=0.01, times=None)
    await asyncio.gather(*(record(client, trip_id=f"t{n}", km="1") for n in range(3)))
    assert totals(client) == (Decimal(120337), Decimal(3), 3)


async def test_a_conflict_with_another_writer_is_retried(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    fault = testing.inject_fault(client, operation="TransactWriteItems", error="conflict")
    assert await record(client) is Recorded.NEW
    assert fault.triggered == 1
    assert totals(client) == ONCE


async def test_an_unknown_outcome_of_a_write_that_was_not_made(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    testing.inject_fault(client, operation="TransactWriteItems", error="internal")
    testing.inject_fault(client, operation="TransactWriteItems", error="throttling", times=3)
    with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
        await record(client)
    assert stored(client) == {VEHICLE: old_vehicle()}


async def test_a_failure_writes_nothing_and_the_retry_counts(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    testing.inject_fault(client, operation="TransactWriteItems", error="throttling", times=4)
    with pytest.raises(dynamoxy.ThrottlingError):
        await record(client)
    assert stored(client) == {VEHICLE: old_vehicle()}
    assert await record(client) is Recorded.NEW
    assert totals(client) == ONCE


async def test_an_unregistered_vehicle(client: dynamoxy.Client) -> None:
    with pytest.raises(VehicleNotFoundError):
        await record(client)
    assert stored(client) == {}


async def test_the_same_trip_with_another_distance(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    await record(client)
    with pytest.raises(TripConflictError):
        await record(client, km="42")
    assert totals(client) == ONCE


@pytest.mark.parametrize(
    ("trip_id", "km", "driver"),
    [("", "1", "d"), ("a#b", "1", "d"), ("t", "-1", "d"), ("t", "1", "")],
)
async def test_invalid_trips_write_nothing(
    client: dynamoxy.Client, trip_id: str, km: str, driver: str
) -> None:
    load(client, old_vehicle())
    with pytest.raises(dynamoxy.ValidationError):
        await record(client, trip_id=trip_id, km=km, driver=driver)
    assert stored(client) == {VEHICLE: old_vehicle()}


async def test_pages_newest_first_past_broken_items(client: dynamoxy.Client) -> None:
    load(
        client,
        *(old_trip(f"2026-11-0{d}T07:15:00Z", f"t{d}") for d in range(1, 8)),
        old_trip("2026-11-04T99:00:00Z", "broken"),
        old_trip("yesterday", "x"),
    )
    seen: list[str] = []
    token: str | None = None
    while True:
        page = await vehicle_trips(
            client, VIN, since=at(2), until=at(6), page_size=2, token=token
        )
        seen += [trip.trip_id for trip in page.trips]
        token = page.next_token
        if token is None:
            break
    assert seen == ["t5", "t4", "t3", "t2"]  # since included, until excluded

    first = await driver_trips(client, "d-17", since=at(2), until=at(6), page_size=3)
    rest = await driver_trips(
        client, "d-17", since=at(2), until=at(6), page_size=3, token=first.next_token
    )
    assert [t.trip_id for t in first.trips + rest.trips] == ["t5", "t4", "t3", "t2"]


async def test_bad_ranges_and_tokens(client: dynamoxy.Client) -> None:
    load(client, old_trip("2026-11-03T07:15:00Z", "a"), old_trip("2026-11-04T07:15:00Z", "b"))
    page = await vehicle_trips(client, VIN, since=at(1), until=at(9), page_size=1)
    assert page.next_token is not None
    with pytest.raises(dynamoxy.InvalidCursorError):
        await vehicle_trips(client, "other", since=at(1), until=at(9), token=page.next_token)
    with pytest.raises(dynamoxy.InvalidCursorError):
        await driver_trips(client, "d-17", since=at(1), until=at(9), token="nonsense")
    with pytest.raises(ValueError, match="page_size"):
        await vehicle_trips(client, VIN, since=at(1), until=at(9), page_size=0)
    with pytest.raises(ValueError, match="time zone"):
        await vehicle_trips(client, VIN, since=datetime(2026, 1, 1), until=at(9))
    assert (await vehicle_trips(client, VIN, since=at(9), until=at(1))).trips == []
    assert (await driver_trips(client, "d-17", since=at(3), until=at(3))).trips == []


async def test_long_trips_of_a_day_and_one_trip(client: dynamoxy.Client) -> None:
    load(
        client,
        old_trip("2026-11-03T00:00:00Z", "short", km="5"),
        old_trip("2026-11-03T23:59:59Z", "long", km="50"),
        old_trip("2026-11-04T00:00:00Z", "next", km="90"),
    )
    found = await long_trips(client, VIN, date(2026, 11, 3), longer_than=Decimal(5))
    assert [t.trip_id for t in found] == ["long"]
    trip = await get_trip(client, VIN, at(3, 0, 0), "short")
    assert trip is not None and trip.km == 5
    assert await get_trip(client, VIN, at(3, 0, 0), "none") is None
