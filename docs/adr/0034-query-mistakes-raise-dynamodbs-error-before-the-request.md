# 0034: Query mistakes raise DynamoDB's error before the request, saying what to change

Status: Accepted (amends [0030](0030-refused-key-values-raise-validation-error.md)), amended by [0041](0041-the-last-refused-keys-raise-validation-error.md)

## Context

Common query mistakes reached DynamoDB and came back as `ValidationError`s whose messages named
the wrong attribute or none: a `where()` on a field that is not the sort key ("Query condition
missed key schema element: account_id", the partition key), `is_in()` in a key condition, a second
condition on the partition key, a filter on a key attribute. A query by an index's partition key
without `index=` raised `ValueError: the key needs user_id=...`, with no hint of the index. A
table that does not exist answered "Requested resource not found" without its name, and a
refused connection a 390-character dump of the AWS SDK's error chain (issue #175). Coding agents
that learn dynamoxy from its usage guide hit these first.

ADR 0030 kept `ValueError` for mistakes in how a call is made, and the two `where()` calls (or a
sort key value and a `where()`) that dynamoxy already refused raised `ValueError`, while the same
mistake as `where(a & b)` reached DynamoDB and raised `ValidationError`.

## Decision

* Query builders refuse, before any request, what DynamoDB refuses in a query, with a
  `ValidationError` (a `FieldError` for the field in `.errors`) whose message names the call, the
  field and what to write instead: in `where()`, an attribute that is not the sort key of what
  the query reads (with the `index=` whose sort key it is, when an index of the same partition
  key has one), an operator key conditions do not take (`IN`, `<>`, functions other than
  `begins_with`, `AND`/`OR`/`NOT`), `begins_with()` on a number sort key, a comparison with another
  attribute; in `where()` and `filter()`, `between()` with its lower bound above its upper bound
  (the bounds stay out of the message); in a query's `filter()`, the partition or sort key of
  what it reads. Model queries know the key; dict-level queries (`client.table(...)`) are checked
  for the shape of `where()` only.
* These raise `ValidationError`, the class DynamoDB's answer to the same request raises, so a
  mistake raises the same error whether dynamoxy or DynamoDB catches it, and code that caught it
  keeps working. The `ValueError` of two sort key conditions becomes a `ValidationError` too, for
  the same reason. A query whose key arguments miss the partition key stays a `ValueError` (ADR
  0030: a missing key argument), and says which `index=` (or none) the arguments fit.
* A `ResourceNotFoundError` of a call that names its tables (item, query, batch, transaction,
  `DescribeTable`, `DeleteTable`) names the table: its physical name, the model and the logical
  name with the `table_prefix` or `table_names` entry that gave it, where it was looked for
  (region, endpoint or the in-memory store), and what to check. `.table` holds the physical name
  when the call names one table. Code, request id, `.message` (DynamoDB's) and retry
  classification stay. Table names are not personal data: events carry them already.
* A transport error says what failed in one line: `cannot connect to <endpoint>: <cause>` for
  failures to connect (the innermost error of the chain, with `DNS lookup failed` or `TLS
  handshake failed` when that is what failed, and the proxy named when it was the proxy), `the connection to
  <endpoint> failed: <cause>` otherwise. The SDK's `Debug` rendering of the chain is left out, and is built only where its
  text decides the error's kind (credentials), not for every service error.

## Consequences

* Breaking: code that caught `ValueError` around two `where()` conditions catches
  `ValidationError`, and code that matched DynamoDB's messages for these mistakes matches
  dynamoxy's.
* DynamoDB checks every other rule as before; MiniStack runs `<>` in a key condition and query
  filters on key attributes, which DynamoDB documents as refused (the memory backend refuses them
  as DynamoDB does).
* The SDK's error chain is not kept on the error: the innermost error names the cause
  (`Connection refused (os error 111)`, `failed to lookup address information: ...`).
