"""What the web layer calls: each handler answers (status, body)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from decimal import Decimal
from typing import Any

import dynamoxy
from dynamoxy import Client

from shop.models import Account, Counter, Customer, Order, OrderStatus, Plan, Session, Visit

type Answer = tuple[int, Any]


async def signup(client: Client, body: dict[str, str]) -> Answer:
    try:
        customer = await Customer.create(client, **body)
    except dynamoxy.UniqueConstraintError:
        return 409, "the address is taken"
    except dynamoxy.ItemAlreadyExistsError:
        return 409, "exists"
    except ValueError as error:
        return 400, str(error)
    return 201, customer.customer_id


async def get_customer(client: Client, customer_id: str) -> Answer:
    try:
        customer = await client.model(Customer).get(customer_id=customer_id)
    except ValueError as error:
        return 400, str(error)
    return (200, customer.name) if customer is not None else (404, None)


async def change_email(client: Client, customer_id: str, email: str) -> Answer:
    customer = await client.model(Customer).get(customer_id=customer_id)
    if customer is None:
        return 404, None
    await customer.update(Customer.email.set(email))
    return 200, email


async def place_order(client: Client, customer_id: str, order_id: str, total: str, request_id: str) -> Answer:
    async with client.transaction(token=request_id) as tx:
        tx.create(Order(customer_id=customer_id, order_id=order_id, total=Decimal(total)))
        tx.update(Counter.key("orders"), Counter.value.add(1), upsert=True)
    return 201, order_id


async def list_orders(client: Client, customer_id: str, cursor: str | None = None, size: int = 2) -> Answer:
    try:
        page = await Order.query(client, customer_id=customer_id).after(cursor).limit(size).page()
    except ValueError as error:
        return 400, str(error)
    return 200, {"orders": [order.order_id for order in page.items], "next": page.cursor}


async def paid_orders(client: Client, status: str) -> list[str]:
    paid = await Order.query(client, index=Order.by_status, status=OrderStatus.PAID).all()
    newest = await Order.scan(client).filter(Order.status == status).all()
    assert len(newest) == len(paid)
    return [order.order_id for order in paid]


async def pay(client: Client, customer_id: str, order_id: str) -> Answer:
    order = await client.model(Order).get(customer_id=customer_id, order_id=order_id)
    if order is None:
        return 404, None
    await order.update(Order.status.set(OrderStatus.PAID), condition=Order.status == OrderStatus.NEW)
    return 200, order.status.value


async def login(client: Client, session_id: str, user: str) -> datetime:
    session = await client.model(Session).put(
        Session(session_id=session_id, user=user, expires_at=datetime.now(UTC) + timedelta(hours=1))
    )
    return session.expires_at


async def sessions(client: Client, ids: list[str]) -> list[str]:
    return sorted(session.user for session in await client.model(Session).batch_get(ids))


async def visit(client: Client, account_id: str, page: str) -> int:
    accounts = client.model(Account)
    account = await accounts.get(account_id) or Account(account_id=account_id)
    account.visits = [*account.visits, Visit(page=page)]
    await accounts.save(account)
    return len(account.visits)


async def plans(client: Client, owner: str) -> list[str]:
    return [plan.sk for plan in await client.model(Plan).query(owner=owner).all()]
