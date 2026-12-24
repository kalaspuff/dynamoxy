"""Errors of the stock service: mistakes of the caller, and refusals the caller must act on."""

from __future__ import annotations

from app.models import OrderStatus


class InvalidRequest(ValueError):
    """A request the service refuses before any write: the message says what to change."""


class CountBelowReserved(InvalidRequest):
    """A counted quantity lower than what is reserved: release or ship the reservations first."""

    def __init__(self, warehouse: str, article: str, counted: int, reserved: int) -> None:
        super().__init__(
            f"counted {counted} of article {article} in warehouse {warehouse}, but {reserved} are reserved: "
            "release or ship those orders first"
        )
        self.counted = counted
        self.reserved = reserved


class OrderConflict(Exception):
    """An order id was used before for other lines: the order id names one order."""

    def __init__(self, order_id: str) -> None:
        super().__init__(f"order {order_id} exists with other lines; use a new order id")
        self.order_id = order_id


class OrderStateError(Exception):
    """An order cannot move to the wanted status: it is already shipped or released."""

    def __init__(self, order_id: str, status: OrderStatus, wanted: OrderStatus) -> None:
        super().__init__(f"order {order_id} is {status}, it cannot be {wanted}")
        self.order_id = order_id
        self.status = status
        self.wanted = wanted
