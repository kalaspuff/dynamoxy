---
name: dynamoxy
description: Build DynamoDB data access in Python with dynamoxy (typed async ORM with a Rust core) - models, repositories, queries, transactions, unique constraints, single-table design, tests with the in-memory DynamoDB. Use when code imports dynamoxy or a Python service that uses dynamoxy needs to read or write DynamoDB.
---

# Using dynamoxy

Before writing code, read the full usage guide that ships with the installed version; it is
authoritative, and this checklist only points into it (sections in parentheses):

```bash
uv run dynamoxy guide        # or: python -m dynamoxy guide
```

## Checklist

1. **One client per process** (1, 17): one `dynamoxy.Client`, created after `fork()`, shared,
   closed at shutdown (`async with client:`). Environments sharing an account use
   `Client(table_prefix="dev-")`, not environment names in models.
2. **Models** (3): subclass `dynamoxy.Model` (or `dynamoxy.PydanticModel`) with `table="..."`;
   fields are `Attr[T]` with `field()`, `partition_key()`, `sort_key()`, automatic fields
   `created_at()`, `updated_at()`, `version()`, and a `ttl()` field for Time to Live. Field names
   cannot be model API names (`get`, `exists`, `query`, ...): use `attribute_name=`.
3. **Access through the client** (4, 12): the model's classmethods (`User.create(client, ...)`,
   `get`, `get_or_raise`, `exists`, `batch_get`, `query`, `scan`), `client.model(User)` (a
   `Repository[User]`) or a `Repository` subclass with domain methods; no raw DynamoDB calls in
   services. Loaded instances write themselves (`await user.save()`, `.update(...)`,
   `.increment(...)`, `.delete()`). The client argument is optional with
   `dynamoxy.set_default_client(client)` in a web app's lifespan, or `with dynamoxy.use(client):`
   per test.
4. **The write that states the intent** (5): `create` (new only), `save` (version-checked),
   `update` with atomic actions (`User.visits.add(1)`), `put` (overwrite), `delete`. A PATCH body or
   form: `users.patch(key, body.model_dump(exclude_unset=True), fields=[User.name, ...])`, never
   `setattr()`/`getattr()` over request names (`upsert=`/`token=` raise `TypeError` for models with `before_save` hooks or
   rules of the whole item, whose patches are a `save()` of the item as read). A `before_save` hook only changes its instance: it may run
   twice in one call, so messages are sent in `after_save`. After a cut `update()`, a `save()` may refuse an attribute that is no field and that an
   `after_load` hook sets too (`ConditionalCheckFailedError`): `refresh()`, assign it again, repeat. Only what changed on a loaded instance:
   `user.update(*dynamoxy.changes(user))` (`[]` when nothing did: skip the update). An `update()` leaves what was assigned to other
   fields unsaved in the instance (`save()` stores it), and refuses to `add()` to a value that was assigned and not saved.
5. **Keys** (3, 4): every query needs a partition key value; add a `GlobalIndex` per access pattern,
   never `scan()` on request paths. Give keys as values of fields
   (`users.get(User.user_id.eq("u1"))`, which type checkers check), or of the fields key templates
   use (`orders.get(Order.customer_id.eq("c1"), Order.order_id.eq("o1"))`); their text values must
   not contain the template's separators (`#`). Put one between any two values: a template that can give two items one key raises `TypeError`. Fields that existing items hold only in their keys are
   declared `field(from_key=True)`: read from the key, not stored, and refused in conditions (section 9). Refused key values raise `ValidationError` before
   any request.
6. **Queries** (4): `where()` takes one sort key condition, other attributes go in `filter()`;
   mistakes DynamoDB would refuse raise `ValidationError` before the request. `KEYS_ONLY`/`INCLUDE`
   global indexes need `.hydrate()` or `.project(...)`. `consistent=True` to read your own
   writes (not on a global index). Paginate with `page()`/`cursor`/`after(cursor)`. One stored item
   that does not decode stops a read with `ItemDecodeError`; jobs that must go on pass
   `.on_decode_error(handler)` (`batch_get(keys, on_decode_error=handler)`).
7. **Invariants** (6-8): `field(unique=True)`, `version()` for concurrent edits, `condition=` for
   business rules, `client.transaction()` for multi-item changes. After making a field with stored
   items unique, run `repair_unique(skip_duplicates=True)`, resolve the `duplicates` of `verify_unique()`, then run `repair_unique()`. Delete many items of a model with unique fields with
   `delete_many()` (guard items included; `ItemsNotDeletedError.failed` says what is left), never one by one or raw. Backfills and migrations of stored
   items (12): `repository.rewrite(transform, on_decode_error=..., on_progress=...)`, never a scan
   loop that saves (on a model without a version it loses updates and brings deleted items back).
   It writes only what changed. Its function can run again: it changes the instance and returns it, and writes that item in no other way.
8. **Errors** (13, 14): catch `ItemAlreadyExistsError`, `UniqueConstraintError` and
   `VersionConflictError` before `ConditionalCheckFailedError`; `ItemNotFoundError`,
   `ValidationError` (`.errors`), `TransactionCanceledError` (`.cancellation_reasons`). Retries
   are built in (bound a call with `RetryPolicy(total_timeout=...)`, not `asyncio.timeout()`);
   `WriteOutcomeUnknownError` (no `TransportError`, not `.retryable`) means a write may have been
   applied: answer 504, and repeat it with the same `token=` or read the item first. `AfterHookError`: the write was applied and an
   `after_*` hook of it failed, so never make it again (500). Other errors
   are a 503 when `.retryable`. A request that may be retried (web handlers, queue consumers) creates a record
   keyed by its idempotency key in the transaction of its writes, and answers a repeat from it (12);
   `token=` does that for 10 minutes only (one token for each request, made outside the code that retries; a new one for each attempt counts twice), and its `IdempotentParameterMismatchError` does not say whether the
   write was made or refused. Bound its calls with `dynamoxy.deadline()`.
   `ItemDecodeError` (stored data that does not fit) is a 500, and no `ValidationError`.
9. **Untrusted input** (1, docs/guides/security.md): access from the session, never from a key or
   cursor; `Client(cursor_secret=...)` seals a web API's cursors; allowlist attribute names; cap lists of ids and filters; never
   format request data into `dynamoxy.condition()` or PartiQL text. Never log item contents.
10. **Streams** (11): read DynamoDB Streams records with
    `dynamoxy.streams.changes(event, Model, client=client)`, never by decoding images by hand,
    and make effects idempotent (records come at least once).
11. **Tests** (16): `dynamoxy.testing.memory_client()`, the in-memory DynamoDB; seed a store once per
    session (`testing.load(client, *instances)`) and give each test `memory_client(store=testing.snapshot(seeded))`,
    or enable `dynamoxy.pytest_plugin`; `testing.items(client, User)` shows what is stored;
    `dynamoxy.testing.inject_fault()` for throttling, server errors, latency and lost responses.
12. **Types** (3): pyright, mypy, pyrefly and ty all check dynamoxy code, in strict mode too
    (no `Any` of dynamoxy's leaks); compare fields with values of their type (enum members, not
    strings), or the comparison is a `bool` that `filter()` refuses; conditions and update
    actions are typed by model (`Condition[User]`), and another model's are refused; with pydantic's mypy
    plugin, declare pydantic models' indexes `ClassVar[dynamoxy.GlobalIndex]` and set
    `init_typed` and `init_forbid_extra`.

## Skeleton

```python
import dynamoxy
from dynamoxy import Attr, field, partition_key


class User(dynamoxy.Model, table="users"):
    user_id: Attr[str] = partition_key()
    email: Attr[str] = field(unique=True)
    name: Attr[str]
    version: Attr[str] = dynamoxy.version()

    by_email = dynamoxy.GlobalIndex(partition_key=email)


class UserRepository(dynamoxy.Repository[User]):
    async def by_email(self, email: str) -> User | None:
        return await self.query(User.email.eq(email), index=User.by_email).first()


async def main() -> None:
    async with dynamoxy.Client() as client:
        users = UserRepository(client)
        user = await users.create(User(user_id="u1", email="ada@example.com", name="Ada"))
        user.name = "Ada Lovelace"
        await user.save()  # through UserRepository, with the version check
```

<!-- example: setup
async with dynamoxy.Client() as client:  # the table main() expects
    await client.ensure_tables(User)
await main()
-->
