"""Registering, changing and listing vehicles."""

from __future__ import annotations

from decimal import Decimal

import dynamoxy
from dynamoxy import UpdateAction

from app.models import Vehicle
from app.skipping import log_broken


class VehicleExistsError(Exception):
    """The organisation has a vehicle with this VIN already."""


class VehicleNotFoundError(Exception):
    """The organisation has no vehicle with this VIN."""


async def register_vehicle(
    client: dynamoxy.Client,
    org: str,
    vin: str,
    *,
    plate: str,
    status: str = "active",
    odo: Decimal = Decimal(0),
) -> Vehicle:
    """Create a vehicle; raises ``VehicleExistsError`` if it is there."""
    vehicle = Vehicle(org=org, vin=vin, plate=plate, status=status, odo=odo)
    try:
        return await vehicle.create(client)
    except dynamoxy.ItemAlreadyExistsError:
        raise VehicleExistsError(vin) from None
    except dynamoxy.WriteOutcomeUnknownError:
        # Without a write id the library cannot tell whose item is there; equal content is ours.
        stored = await get_vehicle(client, org, vin)
        if stored is None:
            raise
        if (stored.plate, stored.status, stored.odo) == (plate, status, odo):
            return stored
        raise VehicleExistsError(vin) from None


async def get_vehicle(client: dynamoxy.Client, org: str, vin: str) -> Vehicle | None:
    return await client.model(Vehicle).get(Vehicle.org.eq(org), Vehicle.vin.eq(vin), consistent=True)


async def change_vehicle(
    client: dynamoxy.Client,
    org: str,
    vin: str,
    *,
    plate: str | None = None,
    status: str | None = None,
) -> Vehicle:
    """Set the plate and/or the status. Safe to repeat.

    Raises ``VehicleNotFoundError``, and ``ValueError`` when there is nothing to change.
    """
    actions: list[UpdateAction[Vehicle]] = []
    if plate is not None:
        actions.append(Vehicle.plate.set(plate))
    if status is not None:
        actions.append(Vehicle.status.set(status))
    if not actions:
        raise ValueError("give a plate or a status")
    try:
        return await client.model(Vehicle).update((Vehicle.org.eq(org), Vehicle.vin.eq(vin)), *actions)
    except dynamoxy.ItemNotFoundError:
        raise VehicleNotFoundError(vin) from None


async def list_vehicles(
    client: dynamoxy.Client, org: str, *, active_only: bool = False
) -> list[Vehicle]:
    """The organisation's vehicles in VIN order. Items that do not decode are logged and left out."""
    query = client.model(Vehicle).query(Vehicle.org.eq(org)).on_decode_error(log_broken)
    if active_only:
        query = query.filter(Vehicle.status == "active")
    return await query.all()
