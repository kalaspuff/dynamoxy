"""A vehicle's month: the daily summaries checked against the stored trips."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from decimal import Decimal
from typing import Any

import dynamoxy

from app.models import DaySummary, Trip
from app.skipping import BrokenItem, broken_item

# The old service is Node: totals it added up in floating point can be off in the 14th digit.
KM_TOLERANCE = Decimal("0.001")


@dataclass(frozen=True)
class DayReport:
    day: date
    summary_km: Decimal | None  # None: the day has no readable summary
    summary_trips: int | None
    trip_km: Decimal
    trip_count: int

    @property
    def matches(self) -> bool:
        return (
            self.summary_km is not None
            and abs(self.summary_km - self.trip_km) < KM_TOLERANCE
            and self.summary_trips == self.trip_count
        )


@dataclass(frozen=True)
class MonthReport:
    year: int
    month: int
    days: list[DayReport]
    broken: list[BrokenItem]  # trips and summaries of the vehicle that cannot be read

    @property
    def broken_count(self) -> int:
        return len(self.broken)


async def month_report(client: dynamoxy.Client, vin: str, year: int, month: int) -> MonthReport:
    """Report the days of a month that have a summary or a trip.

    All of the vehicle's trips and summaries are read, not only the month's: a broken key such as
    ``TRIP#yesterday#x`` belongs to no month, and no key range is sure to hold it. Every broken
    item of the vehicle is therefore listed, whichever month is asked for.

    The reads are not one snapshot: a trip recorded while the report runs can make its day
    differ. Run the report again before acting on a mismatch of a day that is still open.
    """
    first = date(year, month, 1)
    broken: list[BrokenItem] = []

    def keep(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> None:
        broken.append(broken_item(error, item))

    summaries: dict[date, DaySummary] = {}
    query = client.model(DaySummary).query(DaySummary.vin.eq(vin), consistent=True)
    async for summary in query.on_decode_error(keep):
        if (summary.day.year, summary.day.month) == (first.year, first.month):
            summaries[summary.day] = summary

    totals: dict[date, tuple[Decimal, int]] = {}
    trips = client.model(Trip).query(Trip.vin.eq(vin), consistent=True)
    async for trip in trips.on_decode_error(keep):
        day = trip.start.date()
        if (day.year, day.month) == (first.year, first.month):
            km, count = totals.get(day, (Decimal(0), 0))
            totals[day] = (km + trip.km, count + 1)

    days: list[DayReport] = []
    for day in sorted(summaries.keys() | totals.keys()):
        found = summaries.get(day)
        km, count = totals.get(day, (Decimal(0), 0))
        days.append(
            DayReport(
                day=day,
                summary_km=None if found is None else found.km,
                summary_trips=None if found is None else found.trips,
                trip_km=km,
                trip_count=count,
            )
        )
    return MonthReport(year, month, days, broken)
