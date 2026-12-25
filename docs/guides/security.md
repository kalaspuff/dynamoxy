# Security

dynamoxy usually runs in a web service, between clients it does not trust and DynamoDB. This
page says what an attacker can reach through it, what dynamoxy guarantees, and what the
application must do. To report a vulnerability, see
[SECURITY.md](https://github.com/kalaspuff/dynamoxy/blob/main/SECURITY.md).

## Threat model

| Who | Controls | dynamoxy's position |
| --- | --- | --- |
| API clients | Request data that becomes key values, field values, values in `where()`, `filter()` and update actions, PartiQL parameters, and cursors they hand back | Untrusted input: validated, and never written into expressions |
| The application's developers | Model definitions (field names, `attribute_name=`, templates, entities, indexes), expression text given to `dynamoxy.condition()`, PartiQL statements, the client's configuration and credentials | Trusted: dynamoxy checks them for mistakes, not for malice |
| Whoever reads logs, traces and error reports | Event records, log lines, span attributes and statuses, exception messages | Should learn operations, tables, counts and error codes, never item contents or key values |
| The AWS account | IAM policies, tables, backups, streams, exports | Holds everything dynamoxy stores, guard items of unique values included |

What an attacker gains when a layer fails: reading or changing another tenant's items (a key or
partition taken from a request), breaking uniqueness (a write that reaches a guard item), personal
data in logs (a value quoted in a message), a stalled or exhausted process (input that is cheap to
send and expensive to handle), or code that runs in the build of the wheels (the supply chain).

## What dynamoxy guarantees

- **No injection through values or names.** Every value in an expression is an expression
  attribute value (`:v0`), and every attribute name a placeholder (`#a0`), on every path:
  conditions, filters, key conditions, update actions, projections, transactions, batches and the
  dict-level API. `F("a.b")` names one attribute called `a.b`; paths into documents are built from
  model attributes or `F("a")["b"]`, never parsed from strings. The PartiQL helpers take `?`
  parameters.
- **Validation before I/O.** Model values are validated as the constructor does, and key values a
  field refuses raise `ValidationError` before any request. Numbers outside DynamoDB's range are
  refused before anything writes their digits out, nesting deeper than 32 levels before any
  request. DynamoDB refuses keys and expressions over its size and operator limits (`ValidationError`).
- **Unique values hold.** Guard items share the model's table under `_unique#...` partition keys;
  model writes refuse a partition key value with that prefix (`ValidationError`), and reads find
  nothing at a guard's key, so no read or write of a model tells whether a value is taken or
  changes a guard ([ADR 0032](../adr/0032-writes-refuse-keys-of-guard-items.md)).
- **Cursors are checked.** `after()` refuses, with `InvalidCursorError` before any request, a
  cursor longer than any key needs, one that does not decode, one of another partition, one whose
  key is outside the query's sort key condition (another entity's listing of the partition; model reads, DynamoDB refuses it in dict-level ones), and
  (model reads) one without the key attributes of the query. With `Client(cursor_secret=...)` cursors are
  sealed: encrypted and authenticated, bound to the operation (query or scan) and the query's
  table, index and partition (and a sort key value its key condition fixes)
  ([reading data](reading-data.md#sealed-cursors)).
- **No payload logging.** Events, log records, metrics, `dynamoxy.collect()` records and
  OpenTelemetry spans carry operation names, table and index names, counts, durations, error codes
  and request ids. `Telemetry(record_expressions=True)` adds expressions with their placeholders,
  never values. Exception messages name fields, not values, and name the members of maps by
  position (`scores: .<key 1>: expected int`), since map keys are often user ids or email
  addresses: `FieldError.value` holds the refused value (the whole map), and errors about items hold their key and item (`.key` of
  `ItemNotFoundError`, `ItemDecodeError` and `ConditionalCheckFailedError`, `.item` of the
  latter) for code that needs them, out of `str()` and `repr()`. Where DynamoDB
  quotes values in a message (operands, set elements, an idempotency token, the request a signature was
  made for), dynamoxy leaves them out. The one name that data gives and messages show, cut and quoted, is that of a field
  the model does not have (`patch()`, a dict for a nested document). `tests/integration/test_taint.py` runs every call
  through every kind of failure and looks for values in all of this. Pydantic's own `ValidationError`, which
  the constructor of a pydantic model raises, quotes the input unless the model sets
  `ConfigDict(hide_input_in_errors=True)`.
- **Credentials stay hidden.** `Credentials` and the core's configuration hide secrets in
  `repr()`; `endpoint_url` must be `http://` or `https://` and may not hold credentials. TLS
  certificates are always verified; there is no option to turn that off.
- **A client never becomes somebody else.** Renewing credentials takes new keys, not a new identity: the environment counts as it
  was when the client connected, and credentials from another source, role or account than the first ones are not used,
  whatever `os.environ` and the AWS files say by then. The client works on with the credentials it has, and fails with a
  `CredentialsError` once they have expired, rather than read or write a table of the same name in another account. One case it
  cannot tell: a tool that writes another account's keys into the same profile, without `aws_account_id`. Give each
  account a profile of its own ([how it works](../adr/0063-credentials-are-renewed-ahead-by-no-call.md)).
- **Built in the open.** Wheels are built and published from this repository's workflows, with
  actions pinned to commits, no cache shared with other runs, PyPI trusted publishing, and build
  provenance attestations; dependencies are audited daily.

## What the application must do

- **Decide access from your own data, never from a request's key or a cursor.** The partition
  key of a query (the tenant, the user) comes from the authenticated session. A key from a request
  addresses only what that caller may see: check ownership after a `get()`, or put the owner in
  the key.
- **Seal cursors in APIs.** Give the client a `cursor_secret` (a random secret of at least 32
  bytes from your secret store), so cursors show no key values and cannot be forged or taken to
  another query.

<!-- example: no-run: reads a secret from the environment and connects to AWS -->
```python
import os

import dynamoxy

client = dynamoxy.Client(region="eu-west-1", cursor_secret=os.environ["CURSOR_SECRET"])
```

- **Bound what clients send.** Limit request body sizes in the web framework, cap `limit()` and
  `page_size()` values taken from query strings, and do not take `segments(n)` from a client
  (a parallel scan reads at most `concurrency=`, 16 by default, segments at once, but each of its
  `n` segments costs a request). Give
  text fields `max_length=` (a `pattern=` is checked after it, with Python's backtracking `re`).
- **Bound the lists clients send, too.** `batch_get()`, `delete_many()` and batch writers take lists of any length and
  make as many requests as it takes: for 10,000 ids `batch_get()` sends 100 and a batch writer 400, and `delete_many()` writes in
  transactions, at twice the write capacity. Cap the ids of
  a request, the steps it adds to a transaction, and the terms of a filter you build from it: `|`, `&` and `filter()`
  in a loop copy the terms so far each time (use `is_in()`, of up to 100 values, or one `dynamoxy.or_(*terms)`), and DynamoDB refuses an
  expression over 4 KB anyway. Give `hydrate()` a `page_size()`: a page of a `KEYS_ONLY` index
  can hold thousands of keys, whose whole items are read together.
- **Give sets of numbers and of `UUID`s that clients fill a `max_length=`**, a few hundred, and
  check it before you build the `set`. Python hashes both without a random key, so a client can
  choose 10,000 of them that collide: building the set, which every read of the item does again,
  then blocks the event loop for a second. Text and bytes are hashed with a random key, and
  dynamoxy's own maps of stored names and keys are safe.
- **Say which fields a request may change.** `users.patch(key, body, fields=[User.name, User.nickname])`
  refuses the others, and in any case keys, automatic, derived and immutable fields, unknown names, and
  values that the model's validators refuse for the item as stored.
  `save()` of an instance whose attributes were set in a loop over the body refuses a changed key or immutable field and
  invalid values only: it stores any other field the body names
  ([partial updates](writing-data.md#partial-updates-from-a-dict)).
- **Choose attribute names from an allowlist.** A sort, filter or projection field taken from a
  query string can name any stored attribute (`_wid`, another entity's data), and a filter on it
  answers whether a value matches even when the attribute is not returned. Map request names to
  model attributes yourself:

<!-- example: setup
from typing import Any

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, sort_key


class Article(Model, table="security-articles"):
    author_id: Attr[str] = partition_key()
    article_id: Attr[str] = sort_key()
    title: Attr[str] = field(default="")
    rating: Attr[int] = field(default=0)


client = dynamoxy.testing.memory_client(tables=(Article,))
articles = client.model(Article)
-->

```python
PUBLIC: dict[str, dynamoxy.Path[Any]] = {"title": Article.title, "rating": Article.rating}


async def list_articles(author_id: str, fields: list[str]) -> list[dict[str, Any]]:
    try:
        attributes = [PUBLIC[name] for name in fields]
    except KeyError:
        raise ValueError("unknown field") from None  # answer 400
    page = await articles.query(Article.author_id.eq(author_id)).project(*attributes).page()
    return page.items


assert await list_articles("a1", ["title"]) == []
```

- **Keep expression text and statements constant.** `dynamoxy.condition()` takes expression text,
  and PartiQL helpers take statements: write them in code, and pass what comes from requests in
  `names=`/`values=` and `?` parameters only.
- **Key template values hold no separator.** A text value, or a list or map with text, that holds the template's separator (`#`)
  could render another item's key (`order_id="5#LINE#1"`, the key of a line of order 5): dynamoxy
  refuses such text values with `ValidationError` before any request, and refuses values of a key
  field itself (`Order.sk.eq(...)`) without the template's form. Such a value is taken as stored, separators included, and
  may name another entity's item: give the fields (`Order.order_id.eq(...)`) what comes from requests, not the key. A template that must take them
  names the field in `KeyTemplate(..., allow_separators=[...])` ([ADR 0037](../adr/0037-key-template-values-hold-no-separator.md)).
  Ids that people choose freely, such as a tenant's name, need [an encoded form](patterns.md#multi-tenancy) there.
- **A key says its values.** A template that can give two sets of values one key (`"T{tenant_id}U{user_id}"`) raises `TypeError` when the
  model is first used: put a `#` between the values ([single-table design](single-table-design.md#separators-in-values)). Search
  the code for `allow_ambiguous=True`, which accepts such a template: a user who chooses an id there may reach another tenant's item
  ([ADR 0067](../adr/0067-a-key-says-its-values.md)). A format that cuts or pads text (`{user_id:.8}`) gives values one text too, and is not refused.
- **Keep secrets and personal data out of keys and unique fields where you can.** Keys and guard
  keys (which hold unique values as they are) appear in table exports, backups, streams and
  CloudWatch Contributor Insights. Model `repr()` shows field values, as dataclasses do: mark
  sensitive fields `field(repr=False)` before logging instances. The `repr()` of pages, conditions, update actions and
  `Get` shows their values too.
- **Grant least privilege.** Give the service's role only the item actions it uses, on its own
  tables and their indexes (`arn:...:table/<name>` and `arn:...:table/<name>/index/*`), and keep
  admin actions (`CreateTable`, `UpdateTable`, `DeleteTable`, backups) for deploy roles; see
  [Deployment](deployment.md#iam-permissions). Separate environments by table prefix in IAM too.
- **Send nothing in clear text.** Use `http://` endpoints only for local emulators; proxies from
  `HTTPS_PROXY`, `HTTP_PROXY` and `NO_PROXY` are honoured, as the AWS SDKs do.
- **Map errors to answers.** `ValidationError` (`InvalidCursorError` included) is invalid input
  (400 or 422), in a single write, a transaction, a batch or a PartiQL statement. What only DynamoDB refuses (a key over
  2,048 bytes) raises `TransactionCanceledError` from a transaction (which a write that sets a `unique` value is) and `UnprocessedItemsError` from a batch; `ItemNotFoundError` 404; `ConditionalCheckFailedError` 409; `ItemDecodeError`, a
  stored item that does not fit its model, 500; `WriteOutcomeUnknownError` 504 (the write may have been
  applied), `AfterHookError` 500 (it was applied, its hook failed), and others 503 when `.retryable`. Do not return `str(error)` of other errors to clients.
