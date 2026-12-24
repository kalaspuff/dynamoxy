# Parity with DynamoDB

dynamoxy's in-memory backend models DynamoDB's semantics and error messages, so that tests on it
fail where production would. Where the DynamoDB documentation, moto's `aws_verified` tests and
dynoxide-rs's captures say nothing, the answers come from DynamoDB itself: this directory keeps
what was asked, what DynamoDB answered, and what the emulators answer, for the next change that
needs them.

## The probes

[`scripts/probe_dynamodb.sh`](../../scripts/probe_dynamodb.sh) asks DynamoDB with the AWS CLI. It
creates tables named `dynamoxy-probe-<random>-*`, logs every request and answer (account ids
masked), and deletes the tables at the end, also when interrupted. A maintainer with a test
account runs it:

```bash
AWS_PROFILE=<test-account-profile> AWS_REGION=eu-north-1 bash scripts/probe_dynamodb.sh 8   # or 1 to 7
```

`DYNAMODB_PROBE_ENDPOINT=<url>` sends the same requests to an emulator. Round 1 asks the
questions issues #84 to #106 left open; round 2 asks what round 1 left open; round 3 asks where
LocalStack and dynamoxy's tests disagree; round 4 what MiniStack 1.6 began to refuse; round 5
parallel scans' cursors; round 6 what the differential test below found; round 7 what round 6
left open; round 8 every question that was open after it. Write a new round for new questions, with every open question in it, try it against
MiniStack, merge it, and then ask the maintainer directly to run it (the exact command, what it
creates and costs, how long it takes, which log to send back), never through a GitHub issue. Keep
the logs here. The emulator logs were taken with AWS CLI 1.46.2 (rounds 1 to 3) and 1.46.3.

| Log | Target |
| --- | --- |
| [aws-eu-north-1-2026-10-31-round1.log](aws-eu-north-1-2026-10-31-round1.log), [round 2](aws-eu-north-1-2026-10-31-round2.log), [round 3](aws-eu-north-1-2026-10-31-round3.log) | DynamoDB, eu-north-1, 2026-10-31 (AWS CLI 2.37.6) |
| [ministack-1.5.33-round1.log](ministack-1.5.33-round1.log), [round 2](ministack-1.5.33-round2.log), [round 3](ministack-1.5.33-round3.log) | MiniStack 1.5.33 (the emulator of dynamoxy's e2e tests and CI) |
| [localstack-2026.3.0-round1.log](localstack-2026.3.0-round1.log), [round 2](localstack-2026.3.0-round2.log), [round 3](localstack-2026.3.0-round3.log) | LocalStack 2026.3.0, whose DynamoDB is DynamoDB Local 3.3.2 |
| [aws-eu-north-1-2026-12-22-round6.log](aws-eu-north-1-2026-12-22-round6.log) | Round 6 on DynamoDB, eu-north-1, 2026-12-22 (AWS CLI 2.37.6) |
| [aws-eu-north-1-2026-12-23-round4.log](aws-eu-north-1-2026-12-23-round4.log), [round 5](aws-eu-north-1-2026-12-23-round5.log), [round 7](aws-eu-north-1-2026-12-23-round7.log), [round 8](aws-eu-north-1-2026-12-23-round8.log) | Rounds 4, 5, 7 and 8 on DynamoDB, eu-north-1, 2026-12-23 (AWS CLI 2.37.6) |
| [ministack-1.6.4-round4.log](ministack-1.6.4-round4.log), [round 5](ministack-1.6.4-round5.log), [round 6](ministack-1.6.4-round6.log), [round 7](ministack-1.6.4-round7.log), [round 8](ministack-1.6.4-round8.log) | Rounds 4 to 8 on MiniStack 1.6.4, the emulator of dynamoxy's tests and CI since 2026-12-22 (AWS CLI 1.46.3) |
| [ministack-1.6.2-round5.log](ministack-1.6.2-round5.log), [round 6](ministack-1.6.2-round6.log), [localstack-2026.3.0-round6.log](localstack-2026.3.0-round6.log) | Rounds 5 and 6 on MiniStack 1.6.2, which answers every probe of rounds 4 to 7 as 1.6.4 does, and round 6 on LocalStack 2026.3.0 |

## Probing dynamoxy itself

[`scripts/probe_backends.py`](../../scripts/probe_backends.py) asks the same questions through
dynamoxy (models, tables, transactions, PartiQL, native calls) on any target, the in-memory
backend included, and writes the facts to JSON: outcomes, exception classes, codes, messages,
cancellation reasons, sizes and counts. `compare` lists what differs between two runs.

```bash
uv run python scripts/probe_backends.py run --target memory                # probe-memory.json
uv run python scripts/probe_backends.py run --target ministack --endpoint http://127.0.0.1:4599
uv run python scripts/probe_backends.py run --target localstack            # http://127.0.0.1:4566
AWS_PROFILE=<test-account-profile> uv run python scripts/probe_backends.py run --target aws --region eu-north-1
uv run python scripts/probe_backends.py compare probe-aws.json probe-memory.json
uv run python scripts/probe_backends.py iam-policy --account <account-id>  # what a run on AWS needs
```

A run on AWS takes about 15 minutes and costs cents; its tables are named `dynamoxy-probe-*` and
deleted at the end (`cleanup --target aws` deletes what an interrupted run left). The scenarios
on settled writes, tokens, edits, `delete_many()`, cursors and segments, Time to Live, single tables and
the open questions below are newer than the runs on AWS: [the next one](#a-workload-that-checks-its-results)
asks them. The runs are kept here: DynamoDB's in eu-north-1 on 2026-10-31 ([run 1](probe-aws-eu-north-1-2026-10-31.json),
[run 2](probe-aws-eu-north-1-2026-10-31-run2.json) and [run 3](probe-aws-eu-north-1-2026-10-31-run3.json)),
and on 2026-11-01 ([run 4](probe-aws-eu-north-1-2026-11-01.json), dynamoxy 0.4.0),
[the in-memory backend](probe-memory.json), [MiniStack](probe-ministack-1.5.33.json) and
[LocalStack](probe-localstack-2026.3.0.json).

Runs 1 and 2 stopped the `sizes` and `tables` scenarios early (on-demand throttling of eleven 390 KB
writes to a new table, an index backfill longer than the wait); run 3, with more retries and longer
waits, completed them. Run 1's other scenarios and run 3's `sizes` and `tables` hold every fact
the probe asks, and the in-memory backend answers every one of them as DynamoDB does (`compare`
counts the facts both runs hold apart from those only one holds). Run 2 differs in one fact only:
DynamoDB answered the accepted 3.9 MB transaction with an `InternalServerError` once, an unknown
outcome to dynamoxy. The runs led to fixes in the in-memory backend: `DescribeTimeToLive` of a
table being created, `ensure_tables` waiting before it, and how conditions, deletes and checks
count toward a transaction's payload. Against the same facts, MiniStack differs from DynamoDB in
57 and LocalStack in 53, each an emulator difference listed below.

Run 4 repeated the probe after a day of fixes (#203 to #218) and completed every scenario at the
first try. It answers every fact as runs 1 and 3 did, the in-memory backend answers it in every
fact, and MiniStack and LocalStack differ from it in the same 57 and 53 facts as before. One
LocalStack fact reads differently through dynamoxy: giving an index capacity on an on-demand table
still gets an `InternalFailure` from LocalStack, which dynamoxy now settles as applied because the
index already reads 1/1 (#215). DynamoDB Local lists the types of an `attribute_type` operand
error in a different order on each start.

The facts of [the in-memory backend](probe-memory.json) are those of today, and four of them read otherwise
than in run 4 because dynamoxy changed: an item over 400 KB is an `ItemTooLargeError`, and a
transaction of a model that names an item twice is refused before it is sent. [MiniStack
1.6.4](probe-ministack-1.6.4.json) answered the new scenarios too.

## A workload that checks its results

Facts say what one call answers. [`scripts/probe_aws.py`](../../scripts/probe_aws.py) runs dynamoxy the way
applications do and then checks what is stored, with what no emulator gives: transactions that conflict, a table
that throttles, global indexes that lag, connections through a real network. One command runs all of it, the
scenarios above included:

```bash
uv run python scripts/probe_aws.py plan                       # what it creates, and costs at most
uv run python scripts/probe_aws.py iam-policy --account <account-id>
AWS_PROFILE=<test-account-profile> uv run python scripts/probe_aws.py run --region eu-north-1
uv run python scripts/probe_aws.py cleanup --region eu-north-1       # only after a run that was killed
```

It ends with one archive, `dynamoxy-probe-aws-<time>.tar.gz`, which holds no account ids, credentials or
request ids:

- `report.json`: the findings (none, if all is well), how the writes ended, retries and throttles by reason, how
  long indexes lagged, latencies (p50, p99, p99.9) of `get`, `put`, a transaction and a query of 100 items, and how
  connections ended over ten minutes;
- `facts.json`: the answers to the scenarios, for `probe_backends.py compare`;
- `journals/`: every write, from before it was sent to what its caller was told.

Tasks in several processes write versioned, unversioned, unique and single-table items, many of them the same ones,
items near 400 KB and transactions of 100 operations. Some calls are given up on, some processes reach DynamoDB
through a proxy that cuts their TLS connections (`HostileTunnel` in `tests/hostile.py`), and others are killed.
Each write adds its id to the item it writes, so the stored items say which writes they hold:
[`probe_ledger.py`](../../scripts/probe_ledger.py) reports a write that was lost, applied twice, applied in
part or reported as something else than it was, a unique value without exactly one owner and one guard, and versions that do
not fit. A run is held to a budget of requests and bytes ([`probe_budget.py`](../../scripts/probe_budget.py)):
a call that could exceed it is not sent.

`--target memory` and `--target ministack --endpoint <url>` run the same against the in-memory backend, which gets
conflicts, throttling and lost answers injected, and MiniStack. `--fast --workload 20 --steady 5` takes half a minute. After
a change to how writes are planned or settled, undo a part of it and see that the run has findings: it
does without the condition that names pending writes, without pending writes at all, without the condition on the
unique values that a write replaces, and without the condition on a new guard.

## What DynamoDB answered

"Refused" means a `ValidationException` with the message given, unless another error is named.
"memory" is dynamoxy's in-memory backend.

### Reads of attributes an index does not hold (#106)

| Request (index `KEYS_ONLY`, `secret` not projected) | DynamoDB | MiniStack | LocalStack |
| --- | --- | --- | --- |
| `Query` of a local or global index, `FilterExpression` on `secret`, with any `Select` (`ALL_ATTRIBUTES`, `COUNT`) or a `ProjectionExpression` the local index fetches | refused: `One or more parameter values were invalid: Secondary index lsi does not project one or more filter attributes: [secret]` | returns the item | same as DynamoDB |
| the same, `attribute_not_exists(#t) OR #t = :e` on `_type` | refused, each occurrence named: `[_type, _type]` | returns the item | refused, `[_type]` |
| `Query` or `Scan` of a global index, `ProjectionExpression` naming `secret` | refused: `Global secondary index gsi does not project [secret]` | returns what the index holds | same as DynamoDB |
| `Query` or `Scan` of a local index, `ProjectionExpression` naming `secret` | returns `secret`, read from the table | returns what the index holds | same as DynamoDB |
| `Scan` of a local or global index, `FilterExpression` on `secret` | matches nothing (filters the entries) | returns the item | returns the item |
| `Scan` of a local index that fetches the items (`ALL_ATTRIBUTES`, or a projection of `secret`), `FilterExpression` on `secret` | matches: the filter sees the fetched item | returns the item | returns the item |
| `Query` filter on several attributes the index does not hold (`secret = :s AND note = :o`, a nested `m.x`, `size(secret)`, the global index's key `gk` next to `secret`) | each named by its top-level name, in the order of the expression: `[secret, note]`, `[m]`, `[secret]`, `[gk, secret]` (a filter that also names a held attribute was not probed) | returns the item | sorted: `[note, secret]` |
| `ProjectionExpression` of a global index naming `note, m.x, pk, secret` | `Global secondary index gsi does not project [note, m, secret]` (in order, held ones left out) | returns `pk` | `[note, secret, m]` |
| a `Scan` of a global index with both | the projection is refused first | returns an empty item | same as DynamoDB |

The in-memory backend answers like DynamoDB, and model reads refuse these filters and projections
before any request ([ADR 0021](../adr/0021-index-reads-follow-dynamodbs-refusals.md)).

### Expression limits (#97)

| Request | DynamoDB | MiniStack | LocalStack |
| --- | --- | --- | --- |
| `#name` / `:value` placeholder of 255 bytes (with `#`/`:`) | accepted | accepted | accepted |
| placeholder of 256 bytes or more | `ExpressionAttributeNames contains invalid key: The expression attribute map contains a key that is too long; size of key: 256` (`ExpressionAttributeValues` alike) | accepted | same; for values the message ends after `too long;` |
| placeholder `#a-b` or `:a-b`, used or not | `ExpressionAttributeNames contains invalid key: Syntax error; key: "#a-b"` (values alike) | `#a` undefined, or `#a-b` unused | same as DynamoDB |
| attribute name of 65,535 bytes, in an item or through a placeholder | accepted | accepted | `InternalFailure` in an item |
| attribute name of 65,536 bytes in a `PutItem` item | `1 validation error detected: Attribute name is too large, must be less than 65536 bytes` | accepted | `InternalFailure` |
| the same through a placeholder of a `GetItem` | `Attribute name is too large, must be less than 65536 bytes for key #n` | accepted | prefixed `ExpressionAttributeNames contains invalid value: ` |
| the same as a map key in a `PutItem` item, or through a placeholder of an `UpdateItem` `SET` | `1 validation error detected: Attribute name is too large, must be less than 65536 bytes` (`... for key #n`) | accepted | `InternalFailure` for the map key; the placeholder prefixed `ExpressionAttributeNames contains invalid value: `, without the envelope |
| a 256-byte or `#a-b` placeholder, or `attribute_type(a, b)`, in a `PutItem` condition | the same messages as in reads, inside `1 validation error detected: ` | the 256-byte one accepted; `#a` undefined (in the envelope); `attribute_type` evaluated | the same messages, without the envelope |
| `attribute_type(a, b)`, a path as the type, in a filter | `Invalid FilterExpression: Incorrect operand type for operator or function; operator or function: attribute_type, operand type: {S,SS,N,NS,B,BS,BOOL,NULL,L,M,HD,DOUBLE,FLOAT,HDS,FS,DOUBLESET,DICT,DECIMAL,INT,DECIMALSET,INTSET}` | evaluated (matches) | refused, the types in another order |
| the same in an `UpdateItem` condition | prefixed `1 validation error detected: ` (`Invalid ConditionExpression: ...`) | evaluated | refused without the prefix |
| `ExecuteTransaction` of `SELECT`s, one of a missing table | `TransactionCanceledException`, reasons `[None, ResourceNotFound]` (`Requested resource not found` on the missing one, no message on the others) | `ResourceNotFoundException` | `ResourceNotFoundException` |
| `TransactGetItems` of a missing table | `ResourceNotFoundException: Requested resource not found` | same | `Cannot do operations on a non-existent table` |

The in-memory backend answers like DynamoDB. It also puts the expression and placeholder errors of
`PutItem`, `UpdateItem` and `DeleteItem`, and the attribute names they refuse in an item, in the
`1 validation error detected: ` envelope (captured by dynoxide-rs in us-east-1 and eu-west-2, and
measured in rounds 1 and 2; an update of a key attribute stays bare), and refuses a map key of
64 KB or more like a top-level name (round 2).

### Size limits (#93)

| Request | DynamoDB | MiniStack | LocalStack |
| --- | --- | --- | --- |
| `PutItem` of a 190 KB item that an `ALL` local index holds (the item and its entry: 380 KB) | accepted, 191 write units for the table and 191 for the index | same | same |
| the same at 210 KB or 300 KB (over 400 KB together) | `Item size has exceeded the maximum allowed size` | accepted | same as DynamoDB |
| 300 KB without the index key, or held by a `KEYS_ONLY` local index | accepted | accepted | accepted |
| `UpdateItem` growing that item from 150 KB to 210 KB | `Item size to update has exceeded the maximum allowed size` | accepted | accepted |
| `TransactWriteItems` `Put` of the 210 KB item | `TransactionCanceledException`, reason `ValidationError`: `Item size has exceeded the maximum allowed size` | accepted | top-level `ValidationException` |
| `PutItem` of an item an `ALL` local index holds, at the byte | 204,800 bytes taken, 204,801 refused: the entry counts as the item, without overhead | accepted | same as DynamoDB |
| the same for a `KEYS_ONLY` local index (18 bytes of keys) | 409,580 bytes taken, 409,588 refused: the entry counts as the keys it holds | accepted | 409,589 taken, 409,600 refused |
| `TransactGetItems` of ten 390 KB items (3.9 MB) | accepted | accepted | accepted |
| `TransactGetItems` of eleven (4.3 MB) | `Payload in response is too large.` | accepted | the same message with the size appended (`too large.4393159`) |
| `TransactGetItems` of eleven 300 KB binary items (4.4 MB as base64), or of 4,000,900 bytes of items | accepted: the limit counts the items | accepted | accepted |
| `TransactGetItems` of eleven items of 4,194,304 bytes (4 MiB) in all, or one byte more (round 7) | `Payload in response is too large.` for both; the limit lies between 4,194,067 and 4,194,115 bytes (round 8) | accepted | not asked |
| `TransactWriteItems` of eleven `Put`s whose items come to 4,194,304 bytes (round 7) | accepted; one byte more: `Transaction payload size cannot exceed 4MB. Payload Size: 4194305` | both refused: `Transaction request exceeds the 4MB transaction size limit` | not asked |
| `TransactWriteItems` of ten `Update`s writing 390 KB each | accepted | accepted | accepted |
| the same with eleven | `Transaction payload size cannot exceed 4MB. Payload Size: 4393445` | `Transaction request exceeds the 4MB transaction size limit` | `... Payload Size: 4393214` |

The in-memory backend refuses these with DynamoDB's messages and kinds, counts a local index entry
as the attributes it holds, the 4 MB of a read as the items returned (4,194,067 bytes at most), and the payload
size of a write transaction as DynamoDB does, from the request: a put's item, an update's key,
request charge and 8 bytes, a delete's and a check's key, and each one's condition, by the rule
below (measured for every condition form by dynamoxy's probe on AWS). It holds a standalone
`UpdateItem` to 400 KB by the same update charge before it reads the item (dynoxide-rs), and
reports item collection sizes as whole gigabytes, `[0.0, 1.0]` for a small collection.

How DynamoDB counts that payload size (round 2, one change at a time to eleven 390 KB updates
that read 4,393,455): a `Put` counts its item's size (eleven puts of the same items: 4,393,125). An
`Update` counts its key, the update's charge as dynoxide-rs measured it for `UpdateItem` (3 bytes,
19 for each value it sets plus the target's name and the value's size, 1 for each attribute it
removes), and 8 bytes more: a second `SET note = :w` of `"x"` added 24 bytes per update, three more
bytes of key 3. The table's name and placeholder names count nothing, and an
`attribute_not_exists(absent)` condition added 73 bytes per update. Eleven updates of 363,700
bytes were taken, and the limit is 4 MiB (4,194,304 bytes are taken, one more is not: round 7).

| Eleven 390 KB updates (`SET filler = :v`, keys `upd`/`00`..`10`), changed in one way | Payload Size | Source |
| --- | --- | --- |
| none | 4,393,455 | round 2, `93-tx-base`; probe `sizes.payload_updates_11` |
| a second `SET note = :w` of `"x"` | 4,393,719 | round 2, `93-tx-expression` |
| a longer table name, or `#f` for `filler` | 4,393,455 | round 2, `93-tx-long-table`, `93-tx-names` |
| a key `updupd` | 4,393,488 | round 2, `93-tx-long-key`; probe `sizes.payload_updates_longer_key` |
| eleven puts of the same items instead | 4,393,125 | round 2, `93-tx-puts`; probe `sizes.payload_puts_11` |
| `attribute_not_exists(absent)` on each | 4,394,258 | round 2, `93-tx-condition` |
| `attribute_exists(pk)` on each | 4,394,170 | probe `sizes.payload_updates_condition_exists_pk` |
| `attribute_exists(abcdefghij)` on each | 4,394,258 | probe `sizes.payload_updates_condition_exists_long` |
| `note = :w` on each | 4,394,137 | probe `sizes.payload_updates_condition_compare` |
| a delete of a 11-byte key added | 4,393,466 | probe `sizes.payload_updates_plus_delete` |
| a check `attribute_not_exists(pk)` of that key added | 4,393,535 | probe `sizes.payload_updates_plus_check` |
| a put of that key with `attribute_not_exists(pk)` added | 4,393,535 | probe `sizes.payload_updates_plus_put_with_condition` |
| `attribute_exists(ab.cd)` on each | 4,394,346 | probe run 3 `sizes.payload_updates_condition_exists_nested` |
| `note = alt` (two paths) on each | 4,394,324 | probe run 3 `sizes.payload_updates_condition_compare_paths` |
| `size(note) > :w` on each | 4,394,379 | probe run 3 `sizes.payload_updates_condition_compare_size` |
| `note BETWEEN :w AND :w` on each | 4,394,291 | probe run 3 `sizes.payload_updates_condition_between` |
| `note IN (:w, :w)` on each | 4,394,236 | probe run 3 `sizes.payload_updates_condition_in` |
| `begins_with(note, :w)` on each | 4,394,236 | probe run 3 `sizes.payload_updates_condition_begins_with` |
| `contains(note, :w)` on each | 4,394,203 | probe run 3 `sizes.payload_updates_condition_contains` |
| `attribute_type(note, :t)` on each | 4,394,269 | probe run 3 `sizes.payload_updates_condition_attribute_type` |
| `attribute_exists(pk) AND attribute_exists(pk)` on each | 4,395,050 | probe run 3 `sizes.payload_updates_condition_and` |
| `attribute_exists(pk) OR attribute_exists(pk)` on each | 4,395,039 | probe run 3 `sizes.payload_updates_condition_or` |
| `NOT attribute_exists(pk)` on each | 4,394,401 | probe run 3 `sizes.payload_updates_condition_not` |

The probe facts come from dynamoxy's own probe runs on DynamoDB, kept here as
[probe-aws-eu-north-1-2026-10-31.json](probe-aws-eu-north-1-2026-10-31.json) and
[run 3](probe-aws-eu-north-1-2026-10-31-run3.json) (their script, `scripts/probe_backends.py`,
comes with the probe's pull request). They fit one rule, which the in-memory backend follows: a
path in a condition counts as where it is read (1, plus 14 and the element for each element), a
value its size, `size(p)` 22 more than its path, and on top of its operands `attribute_exists`
48, `attribute_not_exists` 52, a comparison 42, `BETWEEN` 55, `IN` 50, `begins_with` 51,
`contains` 48, `attribute_type` 54, `AND` 15, `OR` 14 and `NOT` 21.

### Table updates (#87)

| Request | DynamoDB | MiniStack | LocalStack |
| --- | --- | --- | --- |
| `UpdateTimeToLive` of a table still `CREATING` | `ResourceNotFoundException: Requested resource not found: Table: <name> not found` | accepted (tables are active at once) | accepted (active at once) |
| `DescribeTimeToLive` of a table still `CREATING` (dynamoxy's own probe, `tables.ttl_while_creating`) | `ValidationException: Cannot describe time to live while table is in CREATING state: Current table state is CREATING` | accepted (tables are active at once) | accepted |
| `UpdateTable` of a table still `CREATING` | `ResourceInUseException: Attempt to change a resource which is still in use: Table is being created: <name>` | accepted | accepted |
| switch to `PROVISIONED` with capacity for the table only (one global index) | `One or more parameter values were invalid: ProvisionedThroughput must be specified for index: gsi1` | accepted, the index at 0/0 | `InternalFailure` |
| add a global index without `ProvisionedThroughput` to a provisioned table | `One or more parameter values were invalid: Both ReadCapacityUnits and WriteCapacityUnits must be specified for index: gsi2` | accepted | `InternalFailure` |
| switch back to `PAY_PER_REQUEST` | the indexes' capacity reads 0/0 | 0/0 | keeps 1/1 |
| give an index `ProvisionedThroughput` on an on-demand table | `One or more parameter values were invalid: The only Updates for index: gsi1 when TableThroughputMode is PAY_PER_REQUEST can be to OnDemandThroughput, WarmThroughput` | accepted | `InternalFailure`; dynamoxy reports it applied (since #215 it describes the table after a 5xx, and the index kept 1/1) |
| add a second global index while the first is `CREATING`, the table `UPDATING` or already `ACTIVE` again during the backfill (25 s to 506 s) | `LimitExceededException: Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table` | accepted (indexes are active at once) | same as DynamoDB |

The in-memory backend answers like DynamoDB. It creates tables and indexes at once, but they read
`CREATING` in the first `DescribeTable` after them and `ACTIVE` from the next on, as a caller that
polls until they are active sees them.

### Tables, indexes and restores in progress (round 4)

| Request | DynamoDB | MiniStack 1.6.4 |
| --- | --- | --- |
| `PutItem`, `GetItem`, `Query` and `Scan` of a table still `CREATING` | `ResourceNotFoundException: Requested resource not found` | taken (tables are active at once) |
| `DeleteTable` of a table still `CREATING` | `ResourceInUseException: Attempt to change a resource which is still in use: Table is being created: <name>` | deleted |
| `DescribeTable` after `UpdateTable` added a global index | the table `UPDATING` and the index `CREATING` while DynamoDB allocates it, then the table `ACTIVE` and the index `CREATING` while it backfills | the index `CREATING` |
| `UpdateTable` deleting that index while the table is `UPDATING` | `ResourceInUseException: Attempt to change a resource which is still in use: Index creation is in resource allocation phase. Retry deletion during backfilling phase or when the index is active. Table: <name> Index: gsi` | deleted |
| the same while it backfills | taken: the index is `DELETING` | not asked: it does not backfill |
| `UpdateTable` deleting another, active index meanwhile | `LimitExceededException: Subscriber limit exceeded: Only 1 online index can be created or deleted simultaneously per table` | deleted |
| `DeleteTable` while the index is `CREATING`, also once the table is `ACTIVE` again | `ResourceInUseException: Attempt to change a resource which is still in use: Cannot delete table while indexes are being created, updated, or deleted.` | the same, then deleted |
| `UpdateTimeToLive`: enable, disable at once, enable again | taken (`DescribeTimeToLive` says `ENABLED` at once); `Time to live has been modified multiple times within a fixed interval`; `TimeToLive is already enabled` | the same |
| `DescribeContinuousBackups` 20 s after enabling point-in-time recovery | the earliest and the latest restorable time are both when it was enabled, in whole seconds | same |
| `RestoreTableToPointInTime` at the current time then | taken, though it is after the latest restorable time | taken |

The in-memory backend answers like DynamoDB. A table or index is described as being created once
(an added index twice: allocated, then backfilling), and a read or write refused because its table
is being created counts like a `DescribeTable`, so that code that tries again gets there. It
takes restore times up to the current one, also after the latest restorable time (round 8, below). The table DynamoDB restored to the latest time lacked the item put just
before recovery was enabled, within the same second or so; the in-memory backend has it.

### Parallel scans' start keys (round 5, #328)

| `Scan` with the `LastEvaluatedKey` of segment 0 of 2 as `ExclusiveStartKey` | DynamoDB | MiniStack 1.6.4 |
| --- | --- | --- |
| segment 0 of 2, or the whole table | continues after the key | the same |
| segment 0 of 4 (whose items include the key's) | continues after the key | the same |
| segment 1 of 2, segment 3 of 4 | `The provided starting key is invalid: Invalid ExclusiveStartKey. Please use ExclusiveStartKey with correct Segment. TotalSegments: 2 Segment: 1` | returns items after the key |

The in-memory backend answers like DynamoDB (its segments hold other items than DynamoDB's).
dynamoxy refuses such cursors before the request where it can tell
([ADR 0043](../adr/0043-review-follow-ups-retryable-clock-skew-segment-cursors-no-client.md)).

### Round 3: PartiQL, Time to Live, item collection metrics

| Request | DynamoDB | MiniStack | LocalStack |
| --- | --- | --- | --- |
| `ExecuteStatement` `INSERT` of an item that exists | `DuplicateItemException: Duplicate primary key exists in table` | same | code `DuplicateItem` |
| the same in `ExecuteTransaction` | cancellation reason `DuplicateItem` | `DuplicateItemException` | `ValidationError` |
| the same in `BatchExecuteStatement` | error code `DuplicateItem` | same | same |
| `ExecuteStatement` `SELECT` with `Limit=2` | `NextToken` and `LastEvaluatedKey` | ignores `Limit` | no `LastEvaluatedKey` |
| `DescribeTimeToLive` of a table deleted and created again | `DISABLED` | same | keeps `ENABLED` |
| `ReturnItemCollectionMetrics=SIZE` of `PutItem`, `BatchWriteItem`, `TransactWriteItems` (a small collection) | each returns `SizeEstimateRangeGB` `[0.0, 1.0]` | `PutItem` only | none |
| `PutItem` of 300 KB of binary | accepted | accepted | accepted |

## Differential fuzzing against MiniStack (round 6)

[`tests/integration/test_backend_differential.py`](../../tests/integration/test_backend_differential.py)
runs generated sequences of requests on the in-memory backend and on MiniStack and compares their
answers and stored items. Where they disagreed and the documentation was silent, round 6 of
`scripts/probe_dynamodb.sh` asked DynamoDB ([its log](aws-eu-north-1-2026-12-22-round6.log)).
Before its answers came in, DynamoDB Local (in LocalStack 2026.3.0) decided such cases, and it was
wrong in several, so the in-memory backend followed it there until round 6 (#377 and #387 relied on it).

### What DynamoDB answered (round 6)

| Request (table `pk`, global index on `gk`) | DynamoDB | MiniStack 1.6.4 | DynamoDB Local |
| --- | --- | --- | --- |
| a condition `q = r` of two missing attributes; `q <> r`, `q <> :v` | `=` false, `<>` true | `=` true, `<>` false | as DynamoDB |
| a filter whose first operand its others name again (`a = a`, `a < a`, `m.x = m.x`, `a IN (b, a)`, `a BETWEEN b AND a`, `begins_with(a, a)`, `contains(a, a)`, `attribute_type(a, a)`, `#x = #y` naming `a`) | `Invalid FilterExpression: The first operand must be distinct from the remaining operands for this operator or function; operator: =, first operand: [a]` (`[m, x]` for `m.x`) | evaluated (refuses `contains`) | as DynamoDB |
| the same with `size(a) = a` | taken | taken | taken |
| `GetItem` projecting `pk.x` | `Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key: pk` | taken | as DynamoDB |
| `GetItem` projecting `gk[0]` (an index key) | taken: `{"Item": {}}` | taken | refused (`IndexKey: gk`) |
| `PutItem` with `attribute_exists(gk.x)` | refused: `... not allowed: Key: gk` | condition false | refused, `IndexKey: gk` |
| `UpdateItem` `SET c = pk.x` | refused, `Key: pk`, without the `1 validation error detected: ` envelope | refused: no such attribute | as DynamoDB |
| `TransactWriteItems` `ConditionCheck` of `attribute_exists(gk.x)` | cancelled, reason `ValidationError`: `... not allowed: IndexKey: gk` | `ConditionalCheckFailed` | `ConditionalCheckFailed` |
| `REMOVE q.x` or `DELETE q.x :s` without `q`, in an item that exists | `The document path provided in the update expression is invalid for update` | same | same |
| `REMOVE q.x` of an item that does not exist | taken, nothing stored | same | refused |
| `REMOVE m.q` (`m` a map without `q`) | taken | same | same |
| `REMOVE a` of an item that does not exist, `ALL_NEW` | no attributes, nothing stored | same | adds the key-only item |
| `SET pk = :v` with a failing condition | `One or more parameter values were invalid: Cannot update attribute pk. This attribute is part of the key` | the condition fails first | the condition fails first |
| a projection `a, a`; an update `SET a = :v, a = :v` | `Invalid ProjectionExpression: Two document paths overlap with each other; must remove or rewrite one of these paths; path one: [a], path two: [a]`; the update's the same as `Invalid UpdateExpression: ...` inside `1 validation error detected: ` | "overlap" too | "overlap" too |
| `TransactGetItems` whose projection matches nothing of the item | no item: `{"Responses": [{}]}` | same | an empty item |
| `TransactWriteItems` `Put` of `gk` as a number | cancelled, reason `ValidationError`: `One or more parameter values were invalid: Type mismatch for Index Key gk Expected: S Actual: N IndexName: gsi` | same | same |
| `Update` `SET gk = :n` (a number) with a failing condition | the same reason: the type comes first | same | `ConditionalCheckFailed` |
| `Update` `SET gk = ''`, with or without a failing condition, also beside another action whose condition fails or that succeeds | refused as a whole: `One or more parameter values are not valid. The update expression attempted to update a secondary index key to a value that is not supported. The AttributeValue for a key attribute cannot contain an empty string value.` | same | `ConditionalCheckFailed` when the condition fails |
| `Update` `REMOVE q.x` without `q` | cancelled, reason `ValidationError` (the document path message) | same | refused as a whole |
| `Update` `SET n = :a + :b` past 38 digits (`1 + 1E+125`) | cancelled, reason `ValidationError`: `Number overflow. Attempting to store a number with magnitude larger than supported range` | stored | refused as a whole |
| `Update` `SET gk = :n`, then a `Put` whose condition fails | reasons `[ValidationError, ConditionalCheckFailed]` | `[ValidationError, None]` | as DynamoDB |
| `size(n) >= :zero` of a number, as a condition and a filter | false: `ConditionalCheckFailed`, no item | true | as DynamoDB |
| a `Put` of `gk` as a number, then a `Put` over 400 KB | refused as a whole: `Item size has exceeded the maximum allowed size` | same | same |

The in-memory backend answers each as DynamoDB does (`backend/memory/tests.rs` names the probes).

### What DynamoDB answered (round 7)

| Request (table `pk`, global index on `gk`, local index on `lk`) | DynamoDB | MiniStack 1.6.4 |
| --- | --- | --- |
| a `TransactWriteItems` cancelled for its condition, then the identical request with its `ClientRequestToken` | evaluated anew: cancelled again, or applied once the condition holds | same |
| the same, then another request with that token | `IdempotentParameterMismatchException: Specified idempotent token was used with different request parameters within the idempotency window`, though nothing was written (the same as after a transaction that was applied) | evaluated, and cancelled for its condition |
| `DELETE s :s`, `REMOVE a DELETE s :s`, `REMOVE q.x` of an item that does not exist, alone and in a transaction | taken, nothing stored; 1 write unit, 2 in a transaction | taken; no units in a transaction |
| `REMOVE a SET c = :one`, `REMOVE a ADD c :one`, no expression | the item is created | same |
| `REMOVE q.x SET c = :one` of an item that does not exist | `The document path provided in the update expression is invalid for update`; in a transaction a `ValidationError` reason | the item is created |
| `Query` or `Scan` of the table with `gk.x` or `gk[0]` in its projection or filter; `GetItem`, `BatchGetItem` and `TransactGetItems` projecting it | taken, matches nothing | same |
| `Query` or `Scan` of the index with `gk.x` in its projection or filter | `Key attributes must be scalars; list random access '[]' and map lookup '.' are not allowed: Key: gk` | taken |
| `UpdateItem` `SET c = gk.x`, `SET gk.x = :one`, `REMOVE gk.x`; `gk.x` in the condition of any single write | refused, `Key: gk` | read as missing (`SET gk.x` and `REMOVE gk.x` refused for the document path) |
| `UpdateItem` `SET c = if_not_exists(gk.x, :one)` | refused, `IndexKey: gk` | taken |
| the same paths in a `TransactWriteItems` action, and `pk.x` | cancelled, reason `ValidationError`: `IndexKey: gk`, or `Key: pk` | cancelled as for a missing attribute |
| a transaction's `Put` with `pk` missing or a number, `Update` with a key that is a number, `Update` `SET pk = :v` | cancelled, reason `ValidationError`: `One or more parameter values were invalid: Missing the key pk in the item`, `... Type mismatch for key pk expected: S actual: N`, `The provided key element does not match the schema`, `... Cannot update attribute pk. This attribute is part of the key` | same for a number; the missing key and `SET pk` taken |
| a transaction's `Put` with `gk` `''`, or over 400 KB (also after an action whose condition fails), a condition `a = a`, `SET a = :v, a = :v` | refused as a whole | same, but takes `a = a` and cancels for the paths |
| a transaction's `Update` growing an item over 400 KB, `ADD` to a string, `SET c = a + :one` and `list_append(a, :l)` of a string `a` | cancelled, reason `ValidationError`: `Item size to update has exceeded the maximum allowed size`, `An operand in the update expression has an incorrect data type` | same, but takes `+` and `list_append` |
| `gk` of 2,049 bytes, or `lk` of 1,025, in a `PutItem` or `UpdateItem`, whether the condition holds or not | `One or more parameter values were invalid: Size limit exceeded for Index Key gk Actual Size: 2049 bytes Max Size: 2048 bytes IndexName: gsi` | accepted when the condition holds |
| the same in a transaction | cancelled with that message as the `ValidationError` reason | accepted when the condition holds |
| `UpdateItem` `SET gk = ''` or a number with a failing condition | refused for the index key | `ConditionalCheckFailedException` |
| arithmetic past 38 digits or a missing parent with a failing condition | the condition fails first | same |
| `1 + 1E+50`, `1 + 1E-100`, `ADD n :b` alike | `Number overflow. Attempting to store a number with magnitude larger than supported range` | stored |
| an invalid action beside a `Put` whose condition fails | `[ValidationError, None]` with both on one table, `[ValidationError, ConditionalCheckFailed]` on two (round 6: also on one) | `[ValidationError, None]` (round 6; it takes the index key over the limit) |
| `ADD c :s` with a string; `list_append(:s, :s)` | `1 validation error detected: Invalid UpdateExpression: Incorrect operand type for operator or function; operator: ADD, operand type: STRING, typeSet: ALLOWED_FOR_ADD_OPERAND`; `... operator or function: list_append, operand type: S` | the first without the envelope; the second taken |
| `pk = :x AND sk <> :a` as a key condition | `Invalid KeyConditionExpression: Invalid operator used in KeyConditionExpression` | accepted |

The in-memory backend answers each as DynamoDB does, with two exceptions. It gives every
action of a cancelled transaction its own reason, where DynamoDB sometimes leaves the others at
`None` once one is invalid (the same kind of request got both answers, so tests should not rely
on the reasons beside a `ValidationError`). And its message for `BETWEEN` bounds in the wrong
order leaves out the two values DynamoDB prints, which may be personal data.

The differential test also found that the in-memory backend undercounted numbers in item sizes.
It now counts them as dynoxide-rs measured against DynamoDB (byte-exact, at the 400 KB limit):
1 byte, plus 1 per two significant digits before the decimal point and per two after it, plus 1
for a negative number.

### What DynamoDB answered (round 8)

| Request | DynamoDB | MiniStack 1.6.4 |
| --- | --- | --- |
| `BatchGetItem` of 30 items of 100 KB in one partition, also with `ConsistentRead`, the keys reversed, or a projection of the keys only | 22 items and 8 unprocessed keys each time, other ones each time and in no order; the request's `ConsistentRead` and projection come back with them; 279 read units (558 consistent): 12.5 for an item, 0.5 for an unprocessed key | all 30 |
| the same of 6 items of 300 KB in one partition | 4 items, 2 unprocessed; 151 units | all 6 |
| 15 of the 100 KB items and 5 keys without an item in that partition | 14 items, 5 unprocessed, 4 of them the missing ones | all 15 |
| 30 items of 100 KB in 30 partitions; 100 of 4 KB in one; 8 of 100 KB in each of two tables | everything | everything |
| 14 items of 100 KB in one partition, 14 in 14 others and 6 of 300 KB in another one | 28 items; 1 key of the first partition, 2 of the 14 and 3 of the last unprocessed | everything |
| 4 items of 1 MiB together, or one byte less, and a small one in one partition | all 5 | all 5 |
| `DELETE l[0] :s` that empties a set in a list, sent twice, alone and in a transaction; PartiQL `set_delete` | the element is removed, and the second one changes the next element | same |
| `ADD l[5] :s` past the end, sent twice; PartiQL `set_add` | appends twice | same |
| `ADD l[0] :s`, `DELETE l[0] :s` that leaves elements, `ADD l[0].tags :s`, `DELETE l[0].tags :s`, sent twice | the second one changes nothing | same |
| `REMOVE code` or `DELETE tags :s` with `UPDATED_OLD`, sent twice | the old value, then nothing | same |
| a map member with an empty name, in an item, in a list, in `ExpressionAttributeValues` | `1 validation error detected: Empty attribute name` of `PutItem` and `UpdateItem`; `Empty attribute name` of `Query`, `BatchWriteItem` and `TransactWriteItems` | accepted |
| a table key over its size limit in a transaction's `Put`, `Update`, `Delete`, `ConditionCheck` or `TransactGetItems` | cancelled, reason `ValidationError`: `One or more parameter values were invalid: Size of hashkey has exceeded the maximum size limit of2048 bytes`, `... Aggregated size of all range keys has exceeded the size limit of 1024 bytes`; `None` for another action whose condition fails | a `Put` refused as a whole, the others taken |
| an empty table key in the same | refused as a whole: `One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: pk` | same, but `TransactGetItems` takes it |
| another request with the token of a transaction cancelled for a `TransactionConflict` | `IdempotentParameterMismatchException`; the identical request is evaluated anew | not asked (it has no conflicts) |
| another request with the token of an `ExecuteTransaction` cancelled for its condition, as `ExecuteTransaction` and as `TransactWriteItems` | `IdempotentParameterMismatchException`; the identical request is evaluated anew | taken by `TransactWriteItems` |
| another request with the token of a transaction cancelled for a table key of the wrong type, or refused as a whole (an item over 400 KB) | taken. The first request again gets its `ValidationError` reason, not a mismatch | taken; then a mismatch |
| another request 690 s after a token's first request, which was cancelled | taken | taken |
| the same when the identical request was cancelled again at 301 s | `IdempotentParameterMismatchException`: the ten minutes started anew | taken |
| the identical request at 691 s, cancelled at 0 s and applied at 301 s | answered without being applied again | same |
| the identical request at 692 s, applied at 0 s and repeated at 302 s | applied again: a repeat that was only answered does not start them anew | same |
| `TransactGetItems` of eleven items | 4,194,067 bytes in all taken, 4,194,115 refused: `Payload in response is too large.` | all taken |
| `RestoreTableToPointInTime` at the current time, 7 minutes after enabling recovery (the latest restorable time was 5 minutes ago) | taken | taken |
| the same an hour ahead, or before recovery was enabled | `InvalidRestoreTimeException: RestoreDateTime '<at>' must be within EarliestRestorableDateTime '<earliest>' and LatestRestorableDateTime '<latest>' for table '<table>'` | same |
| `UpdateTable` with one on-demand limit (100/50, then `MaxWriteRequestUnits=60`), of the table or an index | the other one stays: 100/60 | the other one becomes -1 for the table; nothing changes for the index |
| `UpdateTable` with `MaxReadRequestUnits=-1`, then with both -1 | described as -1/60, then without `OnDemandThroughput` | -1/60, then -1/-1 |

The in-memory backend answers each as DynamoDB does. `BatchGetItem`'s numbers fit one rule, which it follows:
each 16 keys of a partition are read together until more than 1 MB was read, counting whole items and
returning the one that crosses it (22 of 30 are 11 of 16 and 11 of 14). DynamoDB's partition may hold several
partition key values, and which keys it leaves is arbitrary, so don't rely on either; the in-memory backend takes
every partition key value for a partition of its own and leaves the last keys of each 16. A token is not
looked at before the table's keys are found valid.

### MiniStack's differences

MiniStack 1.6.4 differs from DynamoDB in these cases, which the test leaves out (its `QUIRKS`):

| Request | DynamoDB (source) | MiniStack 1.6.4 |
| --- | --- | --- |
| an empty string or binary as a key value (`GetItem`, `TransactGetItems`, `BatchWriteItem`) | refused (round 7) | accepted |
| a value of the wrong type for an operator or function (`ADD` of a string, `list_append` of strings, `:v < :list`) | refused in the request (round 7) | taken, or refused only as it is applied |
| `+` or `list_append` of an attribute of the wrong type (`SET a = list_append(a, :l)` where `a` is a string) | `An operand in the update expression has an incorrect data type` (round 7) | taken |
| a function of an item's attribute of another type (`begins_with(n, :s)` where `n` is a number) | false (round 7) | `Incorrect operand type` |
| two missing attributes compared (`q = r`, `q <> r`) | `=` false, `<>` true (round 6) | `=` true, `<>` false |
| `a = a`, `a IN (b, a)`, `begins_with(a, a)`, `attribute_type(a, a)` | `The first operand must be distinct from the remaining operands ...` (round 6) | evaluated (refuses `contains` only) |
| a path into a table key (`pk.x`) anywhere, or into an index key (`gk.x`) in a condition or update, or in a read of the index | `Key attributes must be scalars; ...: Key: pk` (rounds 6 and 7; a transaction cancels with it as a reason, `IndexKey: gk` for an index key) | read as missing |
| a projection naming a path twice, or a path and a path inside it, in `TransactGetItems` | refused (round 7; round 6 for `GetItem`) | `InternalError` |
| a clause twice in an update expression (`SET a = :v SET b = :v`) | refused (round 7) | accepted |
| an `UpdateItem` that sets an index key to `''` or a number, with a failing condition | refused for the index key (round 7) | the condition fails first |
| `REMOVE q.x SET c = :one` of an item that does not exist | refused for the document path (round 7) | creates the item |
| `SET pk = :v` with a failing condition | refused for the key (round 6) | the condition fails first |
| a transaction with an action that fails validation and another whose condition fails | reasons `[ValidationError, ConditionalCheckFailed]` or `[ValidationError, None]` (rounds 6 and 7, below) | `[ValidationError, None]` |
| `size(n)` of a number in a condition or filter (`size(n) >= :zero`) | no value: the comparison is false (round 6) | a size: true |
| arithmetic beyond 38 significant digits (also with a key attribute of an item the update creates: `1E+125 + sk`) | refused (rounds 6 and 7) | stored |
| `contains(b, :v)` of a binary value in a binary attribute that holds it (`b'\x01'` in `b'\x01\x02'`, or `b''`) | true (round 7) | false |
| a query filter on a key attribute, `<>` in a key condition, a key condition value of another type, an unknown `attribute_type` name, `BETWEEN` bounds in the wrong order | refused (round 7) | accepted |
| items over 400 KB with their local index entries (each entry the attributes it holds, so 409,552 bytes with a 50-byte `INCLUDE` entry are too many) | refused (round 1) | accepted |
| a map member with an empty name; a table key over its size limit in a transaction | refused (round 8) | accepted |
| a `BatchGetItem` of more than 1 MB of one partition | some keys unprocessed (round 8) | returns everything |
| `ConsumedCapacity` of `TransactWriteItems` and others | returned (API reference) | left out |
| the capacity of a transaction's update of a missing item that only removes (nothing stored by either) | two write units (round 7) | none |

### Open questions

Round 8 answered the questions that were open after round 7. What it left open, `scripts/probe_backends.py` asks
(`throttled_token`, `tokens`, `tokens_by_the_clock`, `restore`, `batch_get` and `sizes`), in its next run on AWS:

- whether a transaction cancelled for throttling keeps its token (nothing was throttled in round 8), and one
  cancelled with a `ValidationError` reason for something else than the table's key (an index key, an
  operand). The in-memory backend keeps both;
- whether another request that is refused for the token starts its ten minutes anew;
- which writes a restore to a time after the latest restorable one holds. The in-memory backend restores every
  write up to that time;
- whether the keys that `BatchGetItem` leaves for its 16 MB are charged like those it leaves for a partition's
  1 MB, and whether exactly 1 MiB reaches that limit. The in-memory backend charges them, and reads on;
- which mistake a `BatchWriteItem` with a key given twice and an item over 400 KB is refused for (`sizes`, #492). The
  in-memory backend names the first one it meets, table by table in the order of their names, and MiniStack in the order
  they are sent, which the AWS SDK leaves to chance.

### What no probe settles

The in-memory backend also models what no single probe round can measure, from DynamoDB's
documentation:

- how long a table, an index or a restore stays `CREATING` (it is `ACTIVE` from the second
  `DescribeTable` on), and when Time to Live deletes an expired item (only when a test calls
  `MemoryBackend::purge_expired`);
- throttling, `InternalServerError` and other answers DynamoDB gives only under load or failure,
  and `TransactionConflict` between concurrent requests, whose timing a probe cannot control
  (`dynamoxy.testing.inject_fault` produces them on purpose).

## The emulators

- **MiniStack** (`uv run ministack`, part of the test dependencies) is what the e2e tests and CI
  use. It accepts most of what DynamoDB refuses above, so tests of those refusals assert on the
  in-memory backend only (`if backend == "memory":`, with a comment saying what MiniStack does).
- **LocalStack** wraps DynamoDB Local, AWS's own emulator, and is closer to DynamoDB. It runs
  without Docker or an auth token from PyPI (Python 3.13; its dependencies pinned to its release
  date):

  ```bash
  uv venv -p 3.13 /tmp/localstack/venv
  uv pip install -p /tmp/localstack/venv/bin/python --exclude-newer 2026-03-31 'localstack-core[runtime]==2026.3.0'
  FILESYSTEM_ROOT=/tmp/localstack/fs GATEWAY_LISTEN=127.0.0.1:4566 SERVICES=dynamodb EAGER_SERVICE_LOADING=1 \
    DYNAMODB_IN_MEMORY=1 DNS_ADDRESS=0 SKIP_SSL_CERT_DOWNLOAD=1 LOCALSTACK_TELEMETRY_DISABLED=1 \
    /tmp/localstack/venv/bin/python -m localstack.runtime.main
  ```

  It downloads a JDK and DynamoDB Local on its first start (about 20 s, then 2-3 s).
  `DYNAMOXY_TEST_ENDPOINT_URL=http://127.0.0.1:4566 uv run pytest -m e2e` runs the suite
  against it, and `DYNAMOXY_TEST_ENDPOINT_URL=http://127.0.0.1:4566 cargo test -p dynamoxy-core
  --test emulator` the Rust parity scenarios; both pass. The tests' `target` fixture
  (`"memory"`, `"ministack"` or `"localstack"`) skips what LocalStack's free edition lacks
  (backups, point-in-time restores, item collection metrics, `LastEvaluatedKey` of PartiQL pages).
  LocalStack also keeps the Time to Live of a table deleted and created again, sends
  `DuplicateItem` where DynamoDB sends `DuplicateItemException` (dynamoxy reads both as
  `DuplicateItemError`), and gives a duplicate `INSERT` in `ExecuteTransaction` the reason
  `ValidationError` where DynamoDB gives `DuplicateItem` (round 3).
- **MiniStack 1.6** (since dynamoxy's tests moved to it) applies `Limit` to PartiQL pages but
  returns no `LastEvaluatedKey` with them (and 1.6.2's `NextToken` counts the rows read, so rows
  deleted between pages make it skip as many), and refuses some of what DynamoDB refuses and 1.5
  accepted: `DeleteTable` while a global index is being created, a second `UpdateTimeToLive`
  within an hour, and point-in-time restores to the latest restorable time, five minutes behind.
  DynamoDB refuses the first two with the same messages (round 4, above; the first also during the
  backfill, where MiniStack deletes the table).
