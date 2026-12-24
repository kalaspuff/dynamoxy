from __future__ import annotations

from decimal import Decimal

import pytest

import dynamoxy
from app.vehicles import (
    VehicleExistsError,
    VehicleNotFoundError,
    change_vehicle,
    list_vehicles,
    register_vehicle,
)
from dynamoxy import testing
from tests.support import ORG, VIN, load, old_vehicle, stored

KEY = (f"ORG#{ORG}", f"VEH#{VIN}")


async def test_register_writes_only_the_old_attributes(client: dynamoxy.Client) -> None:
    await register_vehicle(client, ORG, VIN, plate="ABC 123", odo=Decimal(120334))
    assert stored(client) == {KEY: old_vehicle()}


async def test_register_twice_is_refused_and_changes_nothing(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    with pytest.raises(VehicleExistsError):
        await register_vehicle(client, ORG, VIN, plate="NEW 1")
    assert stored(client) == {KEY: old_vehicle()}


async def test_register_with_a_lost_response(client: dynamoxy.Client) -> None:
    fault = testing.inject_fault(client, operation="PutItem", lose_response=True)
    await register_vehicle(client, ORG, VIN, plate="ABC 123", odo=Decimal(120334))
    assert fault.triggered == 1
    assert stored(client) == {KEY: old_vehicle()}


async def test_register_over_another_vehicle_with_a_lost_response(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    testing.inject_fault(client, operation="PutItem", error="internal")
    with pytest.raises(VehicleExistsError):
        await register_vehicle(client, ORG, VIN, plate="NEW 1")


@pytest.mark.parametrize("vin", ["", "a#b"])
async def test_register_refuses_a_vin_that_breaks_the_key(
    client: dynamoxy.Client, vin: str
) -> None:
    with pytest.raises(dynamoxy.ValidationError):
        await register_vehicle(client, ORG, vin, plate="ABC")
    assert stored(client) == {}


async def test_change_sets_only_what_is_given(client: dynamoxy.Client) -> None:
    load(client, old_vehicle())
    testing.inject_fault(client, operation="UpdateItem", lose_response=True)
    changed = await change_vehicle(client, ORG, VIN, plate="XYZ 9")
    assert changed.plate == "XYZ 9"
    assert stored(client) == {KEY: old_vehicle() | {"plate": "XYZ 9"}}


async def test_change_of_a_missing_vehicle_creates_nothing(client: dynamoxy.Client) -> None:
    with pytest.raises(VehicleNotFoundError):
        await change_vehicle(client, ORG, VIN, status="idle")
    with pytest.raises(ValueError, match="plate or a status"):
        await change_vehicle(client, ORG, VIN)
    assert stored(client) == {}


async def test_list_one_organisation_and_only_active(client: dynamoxy.Client) -> None:
    load(
        client,
        old_vehicle("a"),
        old_vehicle("b", status="idle"),
        old_vehicle("c", org="other"),
        old_vehicle("d") | {"odo": "unknown"},
    )
    assert [v.vin for v in await list_vehicles(client, ORG)] == ["a", "b"]
    assert [v.vin for v in await list_vehicles(client, ORG, active_only=True)] == ["a"]
