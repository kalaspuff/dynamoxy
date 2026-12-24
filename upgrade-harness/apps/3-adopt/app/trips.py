"""Recording and reading trips."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from enum import Enum

import dynamoxy

from app.models import TRIP_PREFIX, DaySummary, Trip, Vehicle, format_time, whole_second_up
from app.skipping import log_broken
from app.vehicles import VehicleNotFoundError

MAX_PAGE = 500


class Recorded(Enum):
    NEW = "new"
    DUPLICATE = "duplicate"


class TripConflictError(Exception):
    """A trip with this vehicle, start and id is stored with another distance or driver."""


@dataclass(frozen=True)
class TripPage:
    trips: list[Trip]
    next_token: str | None


async def record_trip(
    client: dynamoxy.Client,
    org: str,
    vin: str,
    *,
    start: datetime,
    trip_id: str,
    km: Decimal,
    driver: str,
) -> Recorded:
    """Store a trip and add it to the vehicle's odometer and its day's summary, exactly once.

    The three writes are one transaction on condition that the trip is not there, so sending the
    same trip again, at any later time, changes nothing and returns ``Recorded.DUPLICATE``.

    Raises ``VehicleNotFoundError``, ``TripConflictError``, ``dynamoxy.ValidationError`` (nothing
    written), and dynamoxy's errors of the service; after any of the latter, send the trip again.
    """
    trip = Trip(vin=vin, start=start, trip_id=trip_id, km=km, driver=driver)
    try:
        async with client.transaction() as tx:
            tx.create(trip)  # step 0
            tx.update((Vehicle.org.eq(org), Vehicle.vin.eq(vin)), Vehicle.odo.add(km))  # step 1
            tx.update(
                (DaySummary.vin.eq(vin), DaySummary.day.eq(trip.start.date())),
                DaySummary.km.add(km),
                DaySummary.trips.add(1),
                upsert=True,
            )
    except dynamoxy.TransactionCanceledError as error:
        refused = {
            reason.step
            for reason in error.cancellation_reasons
            if reason.code == "ConditionalCheckFailed"
        }
        if 0 in refused:
            stored = await get_trip(client, vin, trip.start, trip_id)
            if stored is None:
                raise  # removed meanwhile: the sender tries again
            return _duplicate(stored, trip)
        if 1 in refused:
            raise VehicleNotFoundError(vin) from None
        raise
    except dynamoxy.WriteOutcomeUnknownError:
        # The transaction is all or nothing: the trip is there only if it was counted.
        stored = await get_trip(client, vin, trip.start, trip_id)
        if stored is None:
            raise
        _duplicate(stored, trip)
    return Recorded.NEW


def _duplicate(stored: Trip, sent: Trip) -> Recorded:
    if (stored.km, stored.driver) != (sent.km, sent.driver):
        raise TripConflictError(sent.trip_id)
    return Recorded.DUPLICATE


async def get_trip(client: dynamoxy.Client, vin: str, start: datetime, trip_id: str) -> Trip | None:
    return await client.model(Trip).get(
        Trip.vin.eq(vin), Trip.start.eq(start), Trip.trip_id.eq(trip_id), consistent=True
    )


async def vehicle_trips(
    client: dynamoxy.Client,
    vin: str,
    *,
    since: datetime,
    until: datetime,
    page_size: int = 50,
    token: str | None = None,
) -> TripPage:
    """A page of the trips with ``since <= start < until``, newest first.

    A token of another vehicle or range, or a forged one, raises ``dynamoxy.InvalidCursorError``.
    """
    low, high = _range(since, until, page_size)
    if low >= high:
        return TripPage([], None)
    # "TRIP#<high>" sorts before every "TRIP#<high>#<id>", so the upper bound is excluded.
    query = client.model(Trip).query(Trip.vin.eq(vin)).where(
        Trip.sk.between(TRIP_PREFIX + format_time(low), TRIP_PREFIX + format_time(high))
    )
    query = query.descending().limit(page_size).on_decode_error(log_broken)
    if token is not None:
        query = query.after(token)
    page = await query.page()
    return TripPage(list(page.items), page.cursor)


async def driver_trips(
    client: dynamoxy.Client,
    driver: str,
    *,
    since: datetime,
    until: datetime,
    page_size: int = 50,
    token: str | None = None,
) -> TripPage:
    """As ``vehicle_trips``, for a driver. Read from an index: a new trip shows shortly after."""
    low, high = _range(since, until, page_size)
    if low >= high:
        return TripPage([], None)
    # between() includes both ends and the index sort key is the time alone.
    query = client.model(Trip).query(Trip.driver.eq(driver), index=Trip.by_driver).where(
        Trip.gsi1sk.between(format_time(low), format_time(high - timedelta(seconds=1)))
    )
    query = query.descending().limit(page_size).on_decode_error(log_broken)
    if token is not None:
        query = query.after(token)
    page = await query.page()
    return TripPage(list(page.items), page.cursor)


def _range(since: datetime, until: datetime, page_size: int) -> tuple[datetime, datetime]:
    if not 1 <= page_size <= MAX_PAGE:
        raise ValueError(f"page_size must be 1 to {MAX_PAGE}")
    return whole_second_up(since), whole_second_up(until)


async def long_trips(
    client: dynamoxy.Client, vin: str, day: date, *, longer_than: Decimal
) -> list[Trip]:
    """The vehicle's trips that started on a UTC day and were longer than ``longer_than`` km."""
    return await (
        client.model(Trip)
        .query(Trip.vin.eq(vin), consistent=True)
        .where(Trip.sk.begins_with(f"{TRIP_PREFIX}{day.isoformat()}T"))
        .filter(Trip.km > longer_than)
        .on_decode_error(log_broken)
        .all()
    )
