# Streams and Lambda

A table's [DynamoDB stream](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/Streams.html)
records every write to its items, in order per item. A Lambda function subscribed to the stream
receives the records in batches, and is the usual way to react to writes: projections and
counters, search indexes, an outbox, an audit log. `dynamoxy.streams` turns the records into
changes of models, with no dependency of its own.

## Changes of models

<!-- example: setup
from datetime import UTC, datetime
from typing import Any

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key


class Customer(dynamoxy.Model, table="app", entity="Customer"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="PROFILE")
    customer_id: Attr[str]
    orders: Attr[int] = field(default=0)


class Order(dynamoxy.Model, table="app", entity="Order"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="ORDER#{order_id}")
    customer_id: Attr[str]
    order_id: Attr[str]
    counted_at: Attr[datetime | None] = field(default=None)  # set by the stream handler


def stream_event(table: str, item: dict[str, Any]) -> dict[str, Any]:  # as Lambda gets it
    return {
        "Records": [
            {
                "eventID": "1",
                "eventName": "INSERT",
                "eventSource": "aws:dynamodb",
                "eventSourceARN": f"arn:aws:dynamodb:eu-west-1:123456789012:table/{table}/stream/2026-12-01T00:00:00.000",
                "dynamodb": {
                    "Keys": dynamoxy.to_wire({"pk": item["pk"], "sk": item["sk"]}),
                    "NewImage": dynamoxy.to_wire(item),
                    "SequenceNumber": "100",
                    "StreamViewType": "NEW_AND_OLD_IMAGES",
                    "ApproximateCreationDateTime": datetime.now(UTC).timestamp(),
                },
            }
        ]
    }


event = stream_event("app", Order(customer_id="c1", order_id="o1").to_item())
-->

```python
from dynamoxy import streams

for change in streams.changes(event, Customer, Order):   # Iterator[Change[Customer | Order]]
    change.event_name       # "INSERT", "MODIFY" or "REMOVE"
    change.new              # the instance after the change, or None (see view types below)
    change.old              # the instance before it, or None
    change.model            # Customer or Order
    change.key              # the stored primary key: {"pk": "CUSTOMER#c1", "sk": "ORDER#o1"}
    change.expired          # removed by Time to Live
    change.sequence_number  # the record's SequenceNumber
```

`changes()` takes a Lambda event (`{"Records": [...]}`), the response of the streams API's
`GetRecords` (boto3), a list of records or one record, and the models whose changes you want. A
`Change` also holds the record's `event_id`, `table` (from `eventSourceARN`), `created_at` (UTC),
`view_type` and the `record` itself.

Which model a record is:

- Guard items of unique values ([Constraints](constraints-and-concurrency.md)), which dynamoxy
  stores in the same table, are skipped.
- An image whose type attribute (`_type`, set by `entity=`) names a model given is that model's;
  other entities are skipped, so a handler lists only the entities it cares about. Items that no
  other model of the table claims, by its type attribute or its sort key prefix (also a model
  that was not given), are the model's without an entity type, at most one per table, and are
  skipped when there is none.
- A record without images (a `KEYS_ONLY` stream, a `REMOVE` in a `NEW_IMAGE` stream, an `INSERT`
  in an `OLD_IMAGE` stream) is the model's that could have written its key: key attributes and types, and key
  templates, whose values hold no separator (`ORDER#5#LINE#1` is not of `ORDER#{order_id}` when another model
  of the table has `ORDER#{order_id}#LINE#{line}`; the record is skipped if that model was not given). A key that no
  model of the table could have rendered, as of older items, is compared with the prefixes of the templates.
  A key that fits several of the models given raises `StreamRecordError`.

| Stream view type | `new` | `old` |
| --- | --- | --- |
| `NEW_AND_OLD_IMAGES` | after `INSERT` and `MODIFY` | before `MODIFY` and `REMOVE` |
| `NEW_IMAGE` | after `INSERT` and `MODIFY` | `None` |
| `OLD_IMAGE` | `None` | before `MODIFY` and `REMOVE` |
| `KEYS_ONLY` | `None` | `None` |

Enable a stream with `await client.table("shop").update_settings(stream="NEW_AND_OLD_IMAGES")`
([Tables](tables.md)) or `stream=` of `create_tables()`.

## A Lambda handler

Create the client once per execution environment (at module level), and report the record that
failed as a [partial batch response](https://docs.aws.amazon.com/lambda/latest/dg/services-ddb-batchfailurereporting.html)
(`ReportBatchItemFailures` on the event source mapping): Lambda retries the batch from that
record, so the changes before it are not processed again. It also delivers a record more than
once at times, so an effect that must happen once, such as a counter, is written in a
transaction with a marker that refuses the second time:

```python
import asyncio
import logging

import dynamoxy
from dynamoxy import streams

logger = logging.getLogger(__name__)
client = dynamoxy.Client()


async def handle(event: streams.StreamEvent) -> dict[str, list[dict[str, str | None]]]:
    current: str | None = None
    try:
        for change in streams.changes(event, Order, client=client):
            current = change.sequence_number
            if change.event_name == "INSERT" and change.new is not None:
                await count(change.new)
    except dynamoxy.StreamRecordError as error:      # a record that does not decode
        logger.exception("record %s does not decode", error.sequence_number)
        return {"batchItemFailures": [{"itemIdentifier": error.sequence_number}]}
    except dynamoxy.DynamoxyError:                   # a write of the handler failed
        logger.exception("record %s failed", current)
        return {"batchItemFailures": [{"itemIdentifier": current}]}
    return {"batchItemFailures": []}


async def count(order: Order) -> None:
    try:
        async with client.transaction() as tx:
            tx.update(
                {"customer_id": order.customer_id, "order_id": order.order_id},  # by key: the image may be old
                Order.counted_at.set(datetime.now(UTC)),
                condition=Order.counted_at.not_exists(),
                model=Order,
            )
            tx.update({"customer_id": order.customer_id}, Customer.orders.add(1), model=Customer)
    except dynamoxy.TransactionCanceledError as error:
        marker = [reason.code for reason in error.cancellation_reasons if reason.step == 0]
        if marker != ["ConditionalCheckFailed"]:
            raise  # a conflict or throttling, or the customer's update: not counted yet, so try again
        # else counted already, or the order is deleted: such orders are not counted


def handler(event: streams.StreamEvent, context: object) -> dict[str, list[dict[str, str | None]]]:
    return asyncio.run(handle(event))
```

<!-- example: setup
await client.ensure_tables(Customer, Order)  # what AWS invokes the handler with:
await Customer.create(client, customer_id="c1")
placed = stream_event(client.table_name("app"), (await Order.create(client, customer_id="c1", order_id="o1")).to_item())
assert await handle(placed) == {"batchItemFailures": []}
assert await handle(placed) == {"batchItemFailures": []}  # delivered again: counted once
assert (await client.model(Customer).get_or_raise(Customer.customer_id.eq("c1"))).orders == 1
-->

Such a marker says that one event was handled. It writes the item, so the stream delivers a `MODIFY`
for it. It does not fit a projection of values that change (an order's status): a record delivered
again would put an old value back. Give the source items a number that every write adds 1 to, keep it
in the projected item, and write on condition that there is none yet or that it is lower
(`condition=Row.revision.not_exists() | (Row.revision < revision)`). Its `ConditionalCheckFailedError`
says that the row is as new already: catch it and go on, or Lambda retries the record until it
expires. A `version()` is random and says nothing about order.

[examples/stream_handler.py](../../examples/stream_handler.py) runs such a handler on records
built from the in-memory DynamoDB. Other ways to make effects idempotent are in
[Application patterns](patterns.md) (idempotent consumers).

With `client=`:

- instances are bound to the client's repositories, as if read through them: `after_load` hooks
  run, and `save()`, `update()` and `delete()` write through the repository. A versioned model
  checks the image's version, so writing back an image that later writes superseded raises
  `VersionConflictError`.
- records are routed by table: only the records of the tables of the models given (by
  `eventSourceARN`, with the client's `table_prefix` and `table_names`) are read, so models of
  several tables without an entity type can be given together. Each other table is reported as
  `stream.table_skipped`, a warning in the logs: a handler with a wrong prefix handles nothing.
  Without a client, every record is read as one of the models.

Without `client=`, instances are not bound to a repository (as from `Model.from_item()`), and
reading needs no client at all.

## Errors

`changes()` checks the models when it is called (`TypeError`: no models, a model without a
table, two models whose items cannot be told apart) and each record when the iterator reaches
it. A record that cannot become a change raises `StreamRecordError`, a subclass of
`ItemDecodeError` with `.sequence_number`, `.event_id`, `.model`, `.key` and `.errors`: an image
that does not fit its model, typed JSON that is not valid, a record that is not a DynamoDB
Streams record (records of Kinesis Data Streams for DynamoDB are not supported), or a key that
fits several models.

### A record that never decodes

An item that this version of a model cannot read (an older shape, or one that a newer version of the service stored) fails in
the stream as well, also as the old image of a `MODIFY` that repaired it, as a `rewrite()` with `on_decode_error` does. Retrying does not help then: by default
Lambda retries the record until it leaves the stream after 24 hours, and the shard's later records wait for it. A limit
of the retries (`MaximumRetryAttempts` of the event source mapping) is no way out by itself: Lambda then gives up that record and the rest
of its batch, which the handler never reached, and an SQS or SNS on-failure destination is told where they are in the stream, not what they hold.
Put such a record aside yourself and go on. The iterator of `changes()` ends with the error, so give it one record at a time, in a list. (Without the list, a mapping that is no record at all raises `TypeError`, as the
argument is wrong then.) `changes()` takes any mapping or list of records (`streams.StreamEvent`); declare the event yourself, as here, to read from it:

<!-- example: setup
from collections.abc import Mapping


class Queue:
    async def put(self, record: Mapping[str, Any]) -> None: ...


dead_letters = Queue()
-->

```python
async def handle_what_decodes(event: dict[str, list[dict[str, Any]]]) -> dict[str, list[dict[str, str]]]:
    for record in event["Records"]:
        try:
            for change in streams.changes([record], Order, client=client):  # one change, or none
                if change.event_name == "INSERT" and change.new is not None:
                    await count(change.new)
        except dynamoxy.StreamRecordError as error:
            logger.error("record %s does not decode", error.sequence_number)
            await dead_letters.put(record)  # keep it: the write it tells of is not handled
        except dynamoxy.DynamoxyError:  # try again from this record on, not from those put aside before it
            sequence_number = record["dynamodb"]["SequenceNumber"]
            logger.exception("record %s failed", sequence_number)
            return {"batchItemFailures": [{"itemIdentifier": sequence_number}]}
    return {"batchItemFailures": []}
```

<!-- example: setup
undecodable = stream_event(client.table_name("app"), {**Order(customer_id="c1", order_id="o2").to_item(), "counted_at": {"no": "time"}})
placed = stream_event(client.table_name("app"), (await Order.create(client, customer_id="c1", order_id="o3")).to_item())
assert await handle_what_decodes({"Records": [*undecodable["Records"], *placed["Records"]]}) == {"batchItemFailures": []}
assert (await client.model(Customer).get_or_raise(Customer.customer_id.eq("c1"))).orders == 2
-->

Before a version that stores a new shape goes live, deploy stream handlers that read both.

## One item at a time

To decode one image yourself:

<!-- example: setup
class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()


record = stream_event("users", {"pk": "u1", "sk": "-", "user_id": "u1"})["Records"][0]
-->

```python
item = dynamoxy.from_wire(record["dynamodb"]["NewImage"])
user = User.from_item(item)                 # an unbound instance
user = client.model(User).from_item(item)   # bound to the repository: user.save() works
```

Both raise `ItemDecodeError` for an item that is not the model's: a guard item
(`dynamoxy.constraints.is_guard()` tells them), or an item whose type attribute names another
model of the table.

Why it works this way: [ADR 0024](../adr/0024-stream-records-decode-into-model-changes.md).
