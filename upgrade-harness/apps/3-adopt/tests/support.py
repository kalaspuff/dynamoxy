"""Items as the old Node service writes them, and what is stored."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from typing import Any

import dynamoxy
from app.models import Vehicle
from dynamoxy import testing

ORG = "acme"
VIN = "1FTFW1E50NFA00001"


def at(day: int, hour: int = 7, minute: int = 15, month: int = 11) -> datetime:
    return datetime(2026, month, day, hour, minute, tzinfo=UTC)


def old_vehicle(
    vin: str = VIN, status: str = "active", odo: int = 120334, org: str = ORG
) -> dict[str, Any]:
    return {"pk": f"ORG#{org}", "sk": f"VEH#{vin}", "plate": "ABC 123", "status": status, "odo": odo}


def old_trip(
    start: str, trip_id: str, km: str = "41.7", vin: str = VIN, driver: str = "d-17"
) -> dict[str, Any]:
    return {
        "pk": f"VEH#{vin}",
        "sk": f"TRIP#{start}#{trip_id}",
        "km": Decimal(km),
        "driver": driver,
        "gsi1pk": f"DRIVER#{driver}",
        "gsi1sk": start,
    }


def old_day(day: str, km: str, trips: int, vin: str = VIN) -> dict[str, Any]:
    return {"pk": f"VEH#{vin}", "sk": f"DAY#{day}", "km": Decimal(km), "trips": trips}


def load(client: dynamoxy.Client, *items: dict[str, Any]) -> None:
    testing.load_items(client, Vehicle, items)


def stored(client: dynamoxy.Client) -> dict[tuple[str, str], dict[str, Any]]:
    return {(item["pk"], item["sk"]): item for item in testing.items(client, Vehicle)}
