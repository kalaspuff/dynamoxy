from __future__ import annotations

from datetime import date
from decimal import Decimal

import pytest

import dynamoxy
from app.idle import mark_idle_vehicles
from app.reports import month_report
from app.trips import record_trip
from app.vehicles import change_vehicle
from dynamoxy import testing
from tests.support import ORG, VIN, at, load, old_day, old_trip, old_vehicle, stored


async def test_month_report(client: dynamoxy.Client) -> None:
    load(
        client,
        old_trip("2026-11-01T07:00:00Z", "a", km="10"),
        old_trip("2026-11-01T09:00:00Z", "b", km="2.5"),
        old_day("2026-11-01", "12.5", 2),
        old_trip("2026-11-02T07:00:00Z", "c"),  # no summary
        old_day("2026-11-03", "7", 1),  # no trip
        old_trip("2026-10-31T23:59:59Z", "october"),
        old_trip("yesterday", "x"),
        old_trip("2026-11-05T07:00:00Z", "") ,
        old_day("someday", "1", 1),
        old_trip("2026-11-04T07:00:00Z", "kilometres") | {"km": "many"},
    )
    report = await month_report(client, VIN, 2026, 11)
    assert [(d.day.day, d.matches) for d in report.days] == [(1, True), (2, False), (3, False)]
    assert report.days[1].summary_km is None
    assert report.days[2].trip_count == 0
    assert report.broken_count == 4
    assert sorted(item.sk for item in report.broken) == [
        "DAY#someday",
        "TRIP#2026-11-04T07:00:00Z#kilometres",
        "TRIP#2026-11-05T07:00:00Z#",
        "TRIP#yesterday#x",
    ]


async def test_report_bears_floating_point_totals_of_the_old_service(
    client: dynamoxy.Client,
) -> None:
    load(
        client,
        old_trip("2026-11-01T07:00:00Z", "a", km="0.1"),
        old_trip("2026-11-01T09:00:00Z", "b", km="0.2"),
        old_day("2026-11-01", "0.30000000000000004", 2),
    )
    assert (await month_report(client, VIN, 2026, 11)).days[0].matches


async def test_month_report_fails_when_a_read_fails(client: dynamoxy.Client) -> None:
    testing.inject_fault(client, operation="Query", error="AccessDeniedException")
    with pytest.raises(dynamoxy.AccessDeniedError):
        await month_report(client, VIN, 2026, 11)


async def test_recorded_trips_add_up(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    for n in range(3):
        await record_trip(
            client, ORG, VIN, start=at(3, n), trip_id=f"t{n}", km=Decimal("0.1"), driver="d"
        )
    report = await month_report(client, VIN, 2026, 11)
    assert [(d.day, d.trip_km, d.matches) for d in report.days] == [
        (date(2026, 11, 3), Decimal("0.3"), True)
    ]


NOW = at(1, month=12)


def statuses(client: dynamoxy.Client) -> dict[str, str]:
    return {
        item["sk"].removeprefix("VEH#"): item["status"]
        for item in stored(client).values()
        if item["sk"].startswith("VEH#")
    }


async def test_idle_job(client: dynamoxy.Client) -> None:
    load(
        client,
        old_vehicle("recent"),
        old_vehicle("old"),
        old_vehicle("never"),
        old_vehicle("junk"),
        old_vehicle("sold", status="sold"),
        old_vehicle("elsewhere", org="other"),
        old_trip("2026-09-02T07:15:00Z", "t", vin="recent"),  # 90 days before NOW
        old_trip("2026-09-02T07:14:59Z", "t", vin="old"),
        old_trip("yesterday", "x", vin="junk"),
    )
    result = await mark_idle_vehicles(client, ORG, now=NOW)
    assert sorted(result.idled) == ["junk", "never", "old"]
    assert statuses(client) == {
        "recent": "active",
        "old": "idle",
        "never": "idle",
        "junk": "idle",
        "sold": "sold",
        "elsewhere": "active",
    }
    assert stored(client)[(f"ORG#{ORG}", "VEH#old")] == old_vehicle("old", status="idle")
    assert (await mark_idle_vehicles(client, ORG, now=NOW)).idled == []


@pytest.mark.parametrize("change", ["status", "trip"])
async def test_idle_job_loses_to_a_change_at_the_same_moment(
    client: dynamoxy.Client, change: str
) -> None:
    load(client, old_vehicle())
    other = testing.memory_client(store=client.store)
    done = False

    async def meanwhile(
        request: dynamoxy.Request, call_next: dynamoxy.CallNext
    ) -> dynamoxy.Response:
        nonlocal done
        if request.operation == "UpdateItem" and not done:
            done = True
            if change == "status":
                await change_vehicle(other, ORG, VIN, status="workshop")
            else:
                await record_trip(
                    other, ORG, VIN, start=NOW, trip_id="t", km=Decimal(1), driver="d"
                )
        return await call_next(request)

    client.use(meanwhile)
    result = await mark_idle_vehicles(client, ORG, now=NOW)
    assert result.changed_meanwhile == [VIN]
    assert result.idled == []
    assert statuses(client)[VIN] == ("workshop" if change == "status" else "active")


async def test_idle_job_with_a_lost_response(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    testing.inject_fault(client, operation="UpdateItem", lose_response=True)
    assert (await mark_idle_vehicles(client, ORG, now=NOW)).idled == [VIN]


async def test_idle_job_stops_on_an_outage_and_can_be_run_again(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    testing.inject_fault(client, operation="UpdateItem", error="throttling", times=4)
    with pytest.raises(ExceptionGroup) as raised:
        await mark_idle_vehicles(client, ORG, now=NOW)
    assert raised.group_contains(dynamoxy.ThrottlingError)
    assert (await mark_idle_vehicles(client, ORG, now=NOW)).idled == [VIN]
