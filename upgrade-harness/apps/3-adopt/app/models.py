"""The items of the ``fleet-events`` table, exactly as the old service stores them.

Nothing here may add an attribute: the old service breaks on attributes it does not know. So the
models have no entity type (they are told apart by their sort key prefix), no write id
(``write_ids=False``), no version, no timestamps and no unique fields (guard items).
"""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from typing import Any, Final, override

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key
from dynamoxy.codecs import DateTimeCodec, StrCodec

TABLE: Final = "fleet-events"
TRIP_PREFIX: Final = "TRIP#"
DAY_PREFIX: Final = "DAY#"


def format_time(moment: datetime) -> str:
    """The old service's form of a time: UTC, whole seconds, ``2026-11-03T07:15:00Z``."""
    return moment.astimezone(UTC).replace(tzinfo=None).isoformat(timespec="seconds") + "Z"


def whole_second_up(moment: datetime) -> datetime:
    """The first whole second at or after ``moment`` (for the bounds of a range)."""
    if moment.tzinfo is None:
        raise ValueError("times must have a time zone")
    if moment.microsecond == 0:
        return moment
    return moment.replace(microsecond=0) + timedelta(seconds=1)


class SecondsCodec(DateTimeCodec):
    """A UTC time without fractions of a second; fractions given by a caller are dropped."""

    @override
    def validate(self, value: Any) -> datetime:
        return super().validate(value).astimezone(UTC).replace(microsecond=0)

    @override
    def encode(self, value: datetime) -> Any:
        return format_time(value)


class IdCodec(StrCodec):
    """An id held in a key. Refuses ``""``, also when a hand-written key is read."""

    @override
    def validate(self, value: Any) -> str:
        return _not_empty(super().validate(value))

    @override
    def decode(self, value: Any) -> str:
        return _not_empty(super().decode(value))


def _not_empty(value: str) -> str:
    if not value:
        raise ValueError("an id cannot be empty")
    return value


class Vehicle(
    dynamoxy.Model, table="fleet-events", entity=dynamoxy.SortKeyPrefix("VEH#"), write_ids=False
):
    pk: Attr[str] = partition_key(template="ORG#{org}")
    sk: Attr[str] = sort_key(template="VEH#{vin}")
    org: Attr[str] = field(from_key=True, codec=IdCodec())
    vin: Attr[str] = field(from_key=True, codec=IdCodec())
    plate: Attr[str] = field(min_length=1)
    status: Attr[str] = field(min_length=1)
    odo: Attr[Decimal] = field(ge=0)


class Trip(
    dynamoxy.Model, table="fleet-events", entity=dynamoxy.SortKeyPrefix("TRIP#"), write_ids=False
):
    pk: Attr[str] = partition_key(template="VEH#{vin}")
    sk: Attr[str] = sort_key(template="TRIP#{start}#{trip_id}")
    vin: Attr[str] = field(from_key=True, codec=IdCodec())
    start: Attr[datetime] = field(from_key=True, codec=SecondsCodec())
    trip_id: Attr[str] = field(from_key=True, codec=IdCodec())
    km: Attr[Decimal] = field(ge=0)
    driver: Attr[str] = field(min_length=1)
    gsi1pk: Attr[str] = field(template="DRIVER#{driver}")
    gsi1sk: Attr[str] = field(template="{start}")

    by_driver = dynamoxy.GlobalIndex("gsi1", partition_key=gsi1pk, sort_key=gsi1sk)


class DaySummary(
    dynamoxy.Model, table="fleet-events", entity=dynamoxy.SortKeyPrefix("DAY#"), write_ids=False
):
    """The totals of a vehicle's trips that started on one UTC day."""

    pk: Attr[str] = partition_key(template="VEH#{vin}")
    sk: Attr[str] = sort_key(template="DAY#{day}")
    vin: Attr[str] = field(from_key=True, codec=IdCodec())
    day: Attr[date] = field(from_key=True)
    km: Attr[Decimal]
    trips: Attr[int]
