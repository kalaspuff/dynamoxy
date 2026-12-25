"""What a transaction leaves on its instances and says of its failure, where no other test looked."""

from __future__ import annotations

import asyncio
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, F, Model, field, partition_key, testing


class Order(Model, table="transaction-rules"):
    order_id: Attr[str] = partition_key()
    state: Attr[str] = field(default="open")
    total: Attr[int] = field(default=0)


class Versioned(Model, table="transaction-rules-versioned"):
    order_id: Attr[str] = partition_key()
    state: Attr[str] = field(default="open")
    version: Attr[int] = dynamoxy.version()


ORDER = Order.order_id.eq("1")


async def test_a_hook_of_a_transaction_that_is_cut_leaves_its_puts_to_be_settled() -> None:
    """The caller cannot tell that the transaction was applied: a repeat of its ``create()`` finds its own item."""
    async with testing.memory_client(tables=(Order,)) as client:
        orders = client.model(Order)
        cut = True

        @client.hook("after_save", Order)
        async def hook(order: Order, context: dynamoxy.HookContext) -> None:
            if cut:
                raise asyncio.CancelledError

        order = Order(order_id="1", total=5)
        with pytest.raises(asyncio.CancelledError):
            async with client.transaction() as tx:
                tx.create(order)
        cut = False
        await orders.create(order)
        assert [item["total"] for item in testing.items(client, Order)] == [5]


async def test_a_transaction_that_cannot_read_the_items_of_an_unknown_outcome_raises_that() -> None:
    async with testing.memory_client(tables=(Order,), retry=dynamoxy.RetryPolicy.none()) as client:
        testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
        testing.inject_fault(client, operation="GetItem", error="access_denied")
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
            async with client.transaction() as tx:
                tx.create(Order(order_id="1"))


async def test_a_repeated_delete_with_a_token_is_done_only_when_the_items_are_gone() -> None:
    async with testing.memory_client(tables=(Order,)) as client:
        orders = client.model(Order)
        await orders.create(Order(order_id="1"))
        async with client.transaction(token="d1") as tx:
            tx.delete(ORDER)
        async with client.transaction(token="d1") as tx:
            tx.delete(ORDER)
        assert testing.items(client, Order) == []


@pytest.mark.parametrize("stored", [None, {"order_id": "1", "state": "closed"}])
async def test_a_failed_check_says_whether_there_is_an_item(
    client: dynamoxy.Client, stored: dict[str, Any] | None
) -> None:
    await client.create_tables(Order)
    if stored is not None:
        await client.table("transaction-rules").put(stored)
    tx = client.transaction().check_item("transaction-rules", {"order_id": "1"}, F("state") == "open")
    with pytest.raises(dynamoxy.TransactionCanceledError) as caught:
        await tx.create(Order(order_id="2")).commit()
    [error] = caught.value.errors
    assert ("no item has the key" in str(error)) == (stored is None)
    assert ("see .item" in str(error)) == (stored is not None)


async def test_two_operations_on_one_item_are_refused_also_without_a_model(client: dynamoxy.Client) -> None:
    await client.create_tables(Order)
    tx = client.transaction()
    tx.delete_item("transaction-rules", {"order_id": "1"})
    tx.put_item("transaction-rules", {"order_id": "1"})
    with pytest.raises(dynamoxy.ValidationError, match=r"more than once|two operations|one item"):
        await tx.commit()


async def test_an_updated_instance_whose_item_does_not_decode_is_behind_it() -> None:
    """The transaction was applied: ``save()`` of what the instance held before would undo it."""
    async with testing.memory_client(tables=(Order,)) as client:
        orders = client.model(Order)
        order = await orders.create(Order(order_id="1"))
        await client.table("transaction-rules").update({"order_id": "1"}, F("total").set("many"))
        with pytest.raises(dynamoxy.ItemDecodeError):
            async with client.transaction() as tx:
                tx.update(order, Order.state.set("closed"))
        order.state = "open"
        with pytest.raises((dynamoxy.ConditionalCheckFailedError, dynamoxy.ItemDecodeError)):
            await orders.save(order)
        assert testing.items(client, Order)[0]["state"] == "closed"


async def test_a_get_says_what_it_reads() -> None:
    assert repr(dynamoxy.Get(Order, ORDER)).startswith("Get(Order, ")
