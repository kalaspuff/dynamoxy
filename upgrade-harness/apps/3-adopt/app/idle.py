"""The nightly job that marks vehicles without recent trips as idle."""

from __future__ import annotations

import asyncio
from collections.abc import Collection
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from itertools import batched

import dynamoxy

from app.models import TRIP_PREFIX, Trip, Vehicle, format_time, whole_second_up
from app.skipping import log_broken
from app.vehicles import get_vehicle

IDLE = "idle"
IDLE_AFTER = timedelta(days=90)
CONCURRENCY = 16


@dataclass
class IdleResult:
    idled: list[str] = field(default_factory=list[str])  # VINs
    changed_meanwhile: list[str] = field(default_factory=list[str])  # left for the next run


async def mark_idle_vehicles(
    client: dynamoxy.Client,
    org: str,
    *,
    now: datetime | None = None,
    from_statuses: Collection[str] = ("active",),
) -> IdleResult:
    """Set ``idle`` on vehicles with one of ``from_statuses`` and no trip in the last 90 days.

    Each write is made only while the vehicle's status and odometer are the ones read, so a
    change of the status, or a trip recorded meanwhile, wins. Safe to run again after a failure.
    """
    cutoff = whole_second_up((now or datetime.now(UTC)) - IDLE_AFTER)
    vehicles = (
        await client.model(Vehicle)
        .query(Vehicle.org.eq(org), consistent=True)
        .on_decode_error(log_broken)
        .all()
    )
    result = IdleResult()
    candidates = [vehicle for vehicle in vehicles if vehicle.status in from_statuses]
    for group in batched(candidates, CONCURRENCY):
        async with asyncio.TaskGroup() as tasks:
            for vehicle in group:
                tasks.create_task(_mark(client, vehicle, cutoff, result))
    return result


async def _mark(
    client: dynamoxy.Client, vehicle: Vehicle, cutoff: datetime, result: IdleResult
) -> None:
    # ":" sorts after the digits, so a hand-written "TRIP#yesterday" is not a recent trip.
    recent = client.model(Trip).query(Trip.vin.eq(vehicle.vin), consistent=True).where(
        Trip.sk.between(TRIP_PREFIX + format_time(cutoff), TRIP_PREFIX + ":")
    )
    if await recent.exists():  # also counts a trip that does not decode
        return
    try:
        await client.model(Vehicle).update(
            (Vehicle.org.eq(vehicle.org), Vehicle.vin.eq(vehicle.vin)),
            Vehicle.status.set(IDLE),
            condition=(Vehicle.status == vehicle.status) & (Vehicle.odo == vehicle.odo),
        )
    except (dynamoxy.ConditionalCheckFailedError, dynamoxy.ItemNotFoundError):
        result.changed_meanwhile.append(vehicle.vin)
        return
    except dynamoxy.WriteOutcomeUnknownError:
        stored = await get_vehicle(client, vehicle.org, vehicle.vin)
        if stored is None or stored.status != IDLE:
            result.changed_meanwhile.append(vehicle.vin)
            return
    result.idled.append(vehicle.vin)
