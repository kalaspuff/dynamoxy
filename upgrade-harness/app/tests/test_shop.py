from datetime import UTC, datetime
from pathlib import Path

import pytest

import dynamoxy
from dynamoxy import Client, testing
from shop import api, jobs
from shop.models import Counter, Customer, Order, Plan, PlanStep, Session

ADA = {"customer_id": "c1", "tenant": "t1", "email": "ada@example.com", "name": "Ada"}


async def test_signup(shop: Client) -> None:
    assert await api.signup(shop, ADA) == (201, "c1")
    assert (await api.signup(shop, {**ADA, "customer_id": "c2"}))[0] == 409
    assert await api.get_customer(shop, "c1") == (200, "Ada")
    assert await api.get_customer(shop, "nobody") == (404, None)
    assert await api.change_email(shop, "c1", "ada@example.org") == (200, "ada@example.org")


async def test_orders(shop: Client) -> None:
    for number in range(5):
        assert (await api.place_order(shop, "c1", f"o{number}", "9.50", f"request-{number}"))[0] == 201
    status, first = await api.list_orders(shop, "c1")
    assert (status, first["orders"]) == (200, ["o0", "o1"])
    assert (await api.list_orders(shop, "c1", first["next"]))[1]["orders"] == ["o2", "o3"]
    assert (await api.list_orders(shop, "c1", "nonsense!"))[0] == 400
    assert await api.pay(shop, "c1", "o1") == (200, "paid")
    assert await api.paid_orders(shop, "paid") == ["o1"]
    counter = await Counter.get(shop, "orders")
    assert counter is not None and counter.value == 5


async def test_an_order_number_of_the_old_system(shop: Client) -> None:
    await api.place_order(shop, "c9", "2019#17", "1", "request-old")
    order = await Order.get(shop, customer_id="c9", order_id="2019#17")
    assert order is not None
    await order.save()


async def test_sessions(shop: Client, tmp_path: Path) -> None:
    expires = await api.login(shop, "s1", "ada")
    assert await api.sessions(shop, ["s1", "s2"]) == ["ada"]
    assert expires > datetime.now(UTC)
    rows = [Session(session_id=f"x{n}", user=str(n), expires_at=datetime(2030, 1, 1, tzinfo=UTC)) for n in range(40)]
    assert await jobs.import_sessions(shop, rows) == 40
    seen: list[str] = []
    for segment in (0, 1):
        for _ in range(12):
            seen += await jobs.export_sessions(shop, segment, tmp_path / "state.json")
    assert set(seen) >= {row.session_id for row in rows}


async def test_visits(shop: Client) -> None:
    assert [await api.visit(shop, "a1", page) for page in ("/", "/cart")] == [1, 2]


async def test_plans(shop: Client) -> None:
    await shop.model(Plan).create(Plan(owner="ada", sk="plan#1", title="launch"))
    await shop.model(PlanStep).create(PlanStep(owner="ada", sk="plan#step#1", text="write"))
    assert "plan#1" in await api.plans(shop, "ada")


async def test_a_message_sent_twice_counts_once(shop: Client) -> None:
    await jobs.bump(shop, "mails", "event-1")
    await jobs.bump(shop, "mails", "event-1")
    counter = await Counter.get(shop, "mails")
    assert counter is not None and counter.value == 1


async def test_throttling_is_retried(shop: Client) -> None:
    testing.inject_fault(shop, operation="PutItem", error="throttling", times=2)
    await api.login(shop, "s1", "ada")


async def test_a_conflict_is_retried_by_the_queue(shop: Client) -> None:
    testing.inject_fault(shop, operation="TransactWriteItems", error="conflict", times=10)
    with pytest.raises(dynamoxy.TransactionConflictError):
        await jobs.bump(shop, "mails", "event-2")


async def test_no_client() -> None:
    with pytest.raises(TypeError):
        await Customer.get(customer_id="c1")
