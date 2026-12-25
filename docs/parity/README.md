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

A run on AWS takes 15 to 35 minutes and costs cents; its tables, and the two backups it makes, are named `dynamoxy-probe-*` and
deleted at the end (`cleanup --target aws` deletes what an interrupted run left). The runs are kept here:
DynamoDB's in eu-north-1 on 2026-10-31 ([run 1](probe-aws-eu-north-1-2026-10-31.json),
[run 2](probe-aws-eu-north-1-2026-10-31-run2.json) and [run 3](probe-aws-eu-north-1-2026-10-31-run3.json)),
on 2026-11-01 ([run 4](probe-aws-eu-north-1-2026-11-01.json), dynamoxy 0.4.0), on 2026-12-24
([run 5](probe-aws-eu-north-1-2026-12-24.json), with [the workload](#a-workload-that-checks-its-results)) and on
2026-12-25 ([run 6](probe-aws-eu-north-1-2026-12-25.json), the probe as of commit 356431d),
[the in-memory backend](probe-memory.json), MiniStack ([1.5.33](probe-ministack-1.5.33.json) and
[1.6.4](probe-ministack-1.6.4.json)) and [LocalStack](probe-localstack-2026.3.0.json).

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

The facts of [the in-memory backend](probe-memory.json) are those of today. Four of them read otherwise
than in run 4 because dynamoxy changed: an item over 400 KB is an `ItemTooLargeError`, and a
transaction of a model that names an item twice is refused before it is sent.

Run 5 asked the scenarios written since (settled writes, tokens, edits, `delete_many()`, cursors and segments,
Time to Live, single tables, and what round 8 left open), and found [what DynamoDB answers
otherwise](#what-dynamodb-answered-run-5) than before or than the in-memory backend did, which follows it since. What
still differs: how many of 60 items `BatchGetItem` returned, the order in which a batch's tables are looked at,
and what only AWS can answer (`throttled_token`).

Run 6 asked every question that was open after run 5, and [answered them](#what-dynamodb-answered-run-6). It repeats every
fact of run 5 but one: how many of 60 items of 300 KB `BatchGetItem` returns, and for how many units. That, and which of two tables with a mistake a batch
names, is arbitrary. The in-memory backend follows run 6 in every other fact.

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

### The run on DynamoDB of 2026-12-24

dynamoxy at 37f5fcb (after 0.9.1) in eu-north-1: 48,134 requests in 23 minutes, for 0.30 USD ([report](probe-aws-eu-north-1-2026-12-24-report.json)).
No write was lost, applied twice, applied in part or reported as something else than it was. The one finding is the
`restore` scenario, which DynamoDB refused because the table was too new to have backups: `enable_point_in_time_recovery()`
and `create_backup()` wait for them since.

What the run exercised, by the writes in its journals:

| | How often | What it shows |
| --- | --- | --- |
| writes | 11,497: 7,344 done, 3,798 refused, 355 of an unknown outcome | the stored items hold each done one once, and no refused one |
| writes made again after an unknown outcome, then done | 322, of every kind but `patch()`, `update()` by key and the large transactions | none was applied twice |
| writes whose caller never learned the outcome, and that are stored | 112 | answers were lost after DynamoDB applied the write. The proxies of the workload lost 163 of 3,605 requests (reads among them), 87 of them after DynamoDB had run the request |
| versions and unique values | 91 version conflicts, 313 refused unique values, 66 items that `delete_many()` left because they had changed | conflicts were met, and stopped the right write |
| throttling | 3,888 throttled requests of a table with one write unit | calls gave up with `ThrottlingError`, and nothing of them was stored |
| conflicts between transactions | 36 retried, one given up on | |
| the table's stream | 823 items, the last state of all 98 that were still stored | no change was taken back on the way |

Every call that gave up is accounted for: `deadline` by the tenth of the calls that the workload gives up on after at
most 120 ms (their settling reads included) and by the calls that the network part limits, `retry_budget` and
`max_attempts` by the throttled table. DynamoDB answered no request with an `InternalServerError`, so nothing here says how
dynamoxy takes one.

What it shows little or nothing of:

- processes killed in the middle of a write: eight were killed, and only two had a write under way (a `create` and a
  `transaction()`). Lost answers and abandoned calls put DynamoDB in the same state far more often;
- transactions of 100 operations (7) and of 15 (4): all succeeded at once, none was cut, throttled or refused;
- queries of several pages of 1 MB: 4 were read to the end, and one was cut;
- `update(token=)` of a held instance: 15, of which 11 were done;
- global tables, and several regions: not part of it.

Latencies as a client sees them, in milliseconds. The report does not say where the script ran, only that opening
a TLS connection took it 12.6 ms (p50 of 20), so compare them with each other rather than with those of another place:

| Call | Requests | p50 | p99 | p99.9 |
| --- | --- | --- | --- | --- |
| `get` | 6,000 | 10.3 | 15.1 | 23.5 |
| `put` | 6,000 | 12.8 | 18.8 | 24.7 |
| transaction | 3,000 | 27.2 | 36.0 | 65.8 |
| query of 100 items | 3,000 | 17.5 | 24.5 | 43.4 |

A new item was in a global index 10 to 13 ms after its write was acknowledged (p50 of each of the 13 processes, 512
writes in all, the read that found it included), and 98 ms after it at the latest. Over ten minutes of steady calls DynamoDB
closed none of four connections.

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
| `UpdateItem` of a new item with a value of 409,580 bytes, which makes it 409,595 (run 5) | accepted; what the request's charge of October refused | accepted | not asked |
| `TransactWriteItems` of ten `Update`s writing 390 KB each | accepted | accepted | accepted |
| the same with eleven (round 1; [less since](#the-payload-size-of-a-transaction)) | `Transaction payload size cannot exceed 4MB. Payload Size: 4393445` | `Transaction request exceeds the 4MB transaction size limit` | `... Payload Size: 4393214` |

The in-memory backend refuses these with DynamoDB's messages and kinds, counts a local index entry
as the attributes it holds, the 4 MB of a read as the items returned (4,194,067 bytes at most), and the payload
size of a write transaction as DynamoDB does, from the request (below). It refuses a standalone `UpdateItem` before it
reads the item when the values that it writes are over 400 KB (dynoxide-rs), and otherwise by the size of the item it
makes. It reports item collection sizes as whole gigabytes, `[0.0, 1.0]` for a small collection.

#### The payload size of a transaction

DynamoDB counts a transaction's payload otherwise since some time between 2026-11-01 and 2026-12-24. Run 5
asked every request of runs 1 to 4 again: puts still count their items' sizes, and everything else counts less. One rule
gives all 21 sizes to the byte, and the in-memory backend follows it: a put counts its item, another action its key,
and each expression the bytes of its text as sent plus the size of every value, as often as the expression names it.

| Eleven 390 KB updates (`SET filler = :v`, 15 bytes and the value; keys `upd`/`00`..`10`), changed in one way | Payload Size since | until November |
| --- | --- | --- |
| none | 4,393,224 | 4,393,455 |
| a key `updupd` | 4,393,257 | 4,393,488 |
| eleven puts of the same items instead | 4,393,125 | 4,393,125 |
| a delete of a 11-byte key added | 4,393,235 | 4,393,466 |
| a check `attribute_not_exists(pk)` of that key added, or a put of it with that condition | 4,393,259 | 4,393,535 |
| `attribute_exists(pk)` on each (20 bytes) | 4,393,444 | 4,394,170 |
| `attribute_exists(abcdefghij)` on each (28) | 4,393,532 | 4,394,258 |
| `attribute_exists(ab.cd)` on each (23) | 4,393,477 | 4,394,346 |
| `note = :w` on each (9, and `"w"`) | 4,393,334 | 4,394,137 |
| `note = :ww` on each (10, and `"ww"`) | 4,393,356 | 4,394,148 |
| `note = alt` on each (10) | 4,393,334 | 4,394,324 |
| `note BETWEEN :w AND :w` on each (22, and `"w"` twice) | 4,393,488 | 4,394,291 |
| `note IN (:w, :w)` on each (16, and `"w"` twice) | 4,393,422 | 4,394,236 |
| `attribute_exists(pk) AND attribute_exists(pk)` on each (45) | 4,393,719 | 4,395,050 |

| `SET #f = :v`, `#f` for `filler` (run 6) | 4,393,246 | not asked |
| `SET  filler  =  :v`, with three spaces more (run 6) | 4,393,257 | not asked |
| `SET filler = :v DELETE tags :s` (15 more, and `{"abc"}`, run 6) | 4,393,422 | not asked |

The others are facts `sizes.payload_updates_condition_*` of the runs. The name behind a `#placeholder` adds its length to the text as
sent. Each update named it once: that a name counts as often as it is named, as a value does, is the in-memory backend's
reading. It matters within a few KB of 4 MB only.

Until November an update counted a charge that dynoxide-rs had measured for `UpdateItem` (3 bytes, 19 for each value it
sets plus the target's name and the value's size, 1 for each attribute it removes) and 8 bytes more, and a condition a
number of bytes for each function, operator and path (rounds 1 and 2, runs 1 to 4). The in-memory backend counted
so up to dynamoxy 0.9.1. The limit is 4 MiB (4,194,304 bytes are taken, one more is not: round 7).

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

### What DynamoDB answered (run 5)

`scripts/probe_backends.py` on 2026-12-24, in eu-north-1:

| Request | DynamoDB | MiniStack 1.6.4 |
| --- | --- | --- |
| another request with the token of a transaction cancelled because a put gives an index key the wrong type | taken. The first request again gets its `ValidationError` reason, not a mismatch | taken; then a mismatch |
| the same when it was cancelled for an operand of the wrong type (`SET c = a + :one`, `a` a string) | `IdempotentParameterMismatchException`; the identical request is evaluated anew | the same; the identical request is answered as applied |
| the same when it was throttled | taken: a throttled transaction uses no token | not asked (it has no throttling) |
| another request 690 s after a token's first request, when one at 300 s was refused for the token | taken: a request that is refused for the token does not start its ten minutes anew | not comparable: it takes the one at 300 s |
| 4 items of 1 MiB together and a small one in one partition, asked 30 times | 4 items at the least: 1 MiB reaches the limit. With one byte less always all 5 (round 8 asked once, and got all 5 of 1 MiB too) | all 5 |
| 60 items of 300 KB with a partition key value each | 22 items, 38 unprocessed keys; 826 read units | everything |
| `BatchWriteItem` with a key given twice and an item over 400 KB, in one table | the first of the two mistakes, in the order of the requests | same |
| the same with a mistake in each of two tables, twelve times | either one | either one |
| `UpdateContinuousBackups` of a table created just before | `ContinuousBackupsUnavailableException: Backups are being enabled for the table: <table>. Please retry later` | taken |

The in-memory backend answers each as DynamoDB does, but for two. It has every partition key value in a partition of its
own, so that it returns 56 of the 60 items, those of 16 MB; DynamoDB's 22 fit the limit for each 16 keys of a storage
partition if the 60 keys share a few of those, which depends on their hashes. Don't count on `BatchGetItem` to return more than
1 MB. And of two tables with a mistake it always names that of the first by name.

### What DynamoDB answered (run 6)

`scripts/probe_backends.py` of commit 356431d on 2026-12-25, in eu-north-1. The names of the facts are those of
[the run](probe-aws-eu-north-1-2026-12-25.json); those without a scenario are of `partiql_rules`. The in-memory backend answers each as
DynamoDB does. The last column says where it answered otherwise until this run.

PartiQL, of a table with `pk`, `sk` and a local index:

| Statement | DynamoDB | MiniStack 1.6.4 | Changed |
| --- | --- | --- | --- |
| `SELECT size`, `WHERE size = 1`, the same with `group` and `count` (`reserved_*`) | `Statement wasn't well formed, can't be processed: Unexpected keyword`: in quotes they are names | runs | yes |
| `SELECT value FROM ...`; `WHERE value = 1` | `... Expected data manipulation`; `... Unexpected keyword` | runs | the first |
| `SELECT date`, `WHERE date = 1` | `... Expected date string followed by the keyword DATE, found SYMBOL` | runs | yes |
| `SET size = 1`, and the other four words | `... Expected identifier for simple path` | runs | yes |
| `SET l = [?]`, `SET m = {'x': ?}` | `Unsupported data type: Parameter under key root[0] at 1:45:1`, `... root.x at ...` | same | yes |
| `INSERT INTO t VALUE ?` | `Unsupported format in item expression. Please use struct format {...} to express item values for insert statement. at 1:47:1` | runs | yes |
| `INSERT` of `{..., 'n': 1, 'n': 2}` | `Duplicate keys in tuple. Key: n under root at 1:79:3` | stores the last | yes |
| `n IN []` | `IN operator must have a left hand argument of type Variable Reference and right hand argument of type Seq with at least one member` | matches nothing | yes |
| `pk IN [...]` of 51 values | `Too many decomposed read operations for a given query.` | runs | yes |
| `sk = ''` in a `SELECT`, `UPDATE`, `DELETE`, alone or in a batch (`empty_key_*`) | `One or more key attribute values are not valid: The AttributeValue for a key attribute cannot contain an empty string value.` | finds no item | yes |
| the same `DELETE` in a transaction | cancelled, reason `ValidationError`: `One or more parameter values are not valid. The AttributeValue for a key attribute cannot contain an empty string value. Key: sk` | taken | no |
| `pk IN ['a'] AND (n = 5 OR NOT sk = '1')`, also of two values; the same beside `size(pk) > 0` (`negated_key_*`) | refused as beside `pk = 'a'`: `Filter Expression can only contain non-primary key attributes: Primary key attribute: sk`; runs in a scan | refused; the scan too | yes |
| `pk = 'a' AND (z BETWEEN sk AND 'zz' OR n = 5)` (`key_as_bound`) | the same refusal | runs | yes |
| `DELETE ... AND begins_with(n, 1) RETURNING ALL NEW *` (`delete_two_mistakes`) | the wrong operand is named | the `RETURNING` clause | yes |
| `set_add(tags, ?)` with a string, beside a condition that fails or not (`set_*`) | `The second argument to SET_ADD must be a value with type SET at 1:55:4` | the condition fails first | no |
| `ORDER BY pk`, also `ASC` (`order_by_*`) | each partition in descending order of `sk` | ascending | no |
| `pk IN ['a', 'b', 'none']` without `ORDER BY` | by partition key value, as dynoxide-rs captured it too; a scan reads `b` before `a` | the same | yes |
| a `NextToken` with another statement; with another `Limit` (`token_*`) | `NextToken does not match request`; goes on, and a `Limit` that ends the page at the last key gives another token | goes on | yes |

What requests cost:

| Request | DynamoDB | MiniStack 1.6.4 | Changed |
| --- | --- | --- | --- |
| `SELECT` of a small on-demand table without a key in its `WHERE` clause (`units_scan`, `units_scan_filter`, `negated_key_scan`) | 2.0: four partitions of 0.5 each | 2.0 | yes |
| `pk = 'a' AND sk IN [...]` of four keys, three of them there (`units_keys`) | 2.0: a read of each key | 2.0 | yes |
| `pk IN ['a', 'b', 'none']` of small partitions (`units_partitions`); two with `ORDER BY` | 1.5; 1.0: a read of each | the same | yes |
| a transaction's `ConditionCheck` of an item of 20 KB (`units_condition_check`) | 40 write units, no read units | the same | yes |
| a transaction's `Put` that makes an item of 20 KB with a local index entry small (`units_shrunk`), or large again (`units_grown`) | 60: 40 of the table and 20 of the entry, by the larger image | the same | the first |

Other requests:

| Request | DynamoDB | MiniStack 1.6.4 | Changed |
| --- | --- | --- | --- |
| another request with the token of a transaction cancelled because an update gives an index key the wrong type (`tokens.reason_index_key_update*`) | taken, as after a put. The first request again gets its `ValidationError` reason | taken; then a mismatch | yes |
| `PutItem` of an item over 400 KB with the condition `((n = :n))` (`put_two_mistakes`) | the redundant parentheses are named | the size | no |
| `UpdateItem` of a value over 400 KB that the item would not store, or with a condition that fails (`sizes.update_value_over_400kb_*`) | `Item size to update has exceeded the maximum allowed size` | the same | no |
| the item collections of a delete of a missing item, a batch and a transaction (`collections_*`) | each collection once, also of a missing item; none of a `ConditionCheck` | reported of the `ConditionCheck`, left out of the missing item | no |
| `TagResource` with a key that is empty, over 128 characters or holds `#` (`table_settings.tag_*`) | `The Tag Key provided is invalid, Key: team#1` | taken | yes |
| with a value over 256 characters; an empty value | `The Tag Value provided is invalid, Value: ...`; taken | taken | yes |
| with a key `aws:team`; with no tags | `Tag Key cannot be prefixed with aws:, Key: aws:team`; `Atleast one Tag needs to be provided as Input.` | the same; taken | yes |
| restore of an on-demand table as a provisioned one without a capacity, or without that of its global index (`restore_provisioned`) | `Invalid Request: Must override ProvisionedThroughput if BillingMode is overridden to PROVISIONED`, `... to PROVISIONED for index gsi` | `ReadCapacityUnits and WriteCapacityUnits must be greater than zero` | yes |
| `RestoreTableToPointInTime` at the current time (`restore`) | holds every write of the last two minutes | the same | no |

The restore took 3.7 minutes of a table with a few items. Backups of a new table were there at once, where run 5 was refused for them: how long they
take varies. `BatchGetItem` returned 21 of the 60 items of 300 KB for 786.5 units: 777 of the items, and 9.5 for 19 of the 39 keys
it left. Round 8 was charged for each key left, run 5 for 24 of 38. No rule fits the three, and the in-memory backend charges
each. Which keys cost something can only depend on how DynamoDB spreads them, so don't derive a bill from it.

### PartiQL, compared by generated statements

`tests/integration/test_partiql_differential.py` runs generated `ExecuteStatement`, `BatchExecuteStatement` and `ExecuteTransaction`
requests on the in-memory backend and MiniStack. On 2026-12-24 the same requests also went to dynoxide-rs 5.0.1, whose PartiQL follows what its
author captured from DynamoDB in eu-west-2 and us-east-1 from August to November 2026 (its `src/partiql/executor.rs` and `tests/partiql_*.rs` give
the date of each). Where MiniStack disagrees with those captures, the captures decide. The in-memory backend follows them since, and
`crates/dynamoxy-core/src/backend/memory/partiql_tests.rs` has a test of each rule. Run 6 (above) added more:

| Statement | DynamoDB |
| --- | --- |
| `SELECT m.a, l[0]` | the values under `a` and `l[0]`, not nested in `m`; two paths with one name are refused: `Duplicate identifiers in select clause` |
| `NOT IN`, `NOT BETWEEN`, `IS STRING` and other types, `begins_with(a, b)` of two attributes | evaluated |
| `RETURNING MODIFIED OLD *`, `MODIFIED NEW *` | the paths that the update names |
| `ORDER BY pk` | each partition in descending order of the sort key, also with `ASC` |
| a read by key that names a key twice (`pk IN ['a', 'a']`, an `OR` of overlapping ranges of `sk`), or a negated key beside a filter | `Overlapping conditions with range keys are not supported in where clause` and others |
| a key compared with a value of another type | `Key attribute's data type should match its data type in table's schema: Key sk` |
| an index read by its key, with an `OR` of attributes that the index does not hold | refused, as without the `OR` |
| wrong operands, reversed `BETWEEN` bounds, overlapping paths | refused before the table is looked up, or read |
| `Limit` of a read by key | counts the keys that are read, before the other conditions |
| a transaction with a key of the wrong type | cancelled, with a `ValidationError` reason; other mistakes refuse it whole: `Validation failed in TransactStatements[0]: ...` |
| a transaction's `DELETE` of a missing item | the reason `ConditionalCheckFailed` when it is cancelled for another; two units when it is not |
| a statement of more than 8,192 characters | the whole batch or transaction is refused |
| `m.date`, `m.count`, `m.value` and the other 246 reserved words after a dot | `Statement wasn't well formed, can't be processed: Invalid path dot component`; `m."date"` runs |
| `= MISSING`, `IN [MISSING]` | `MISSING must be compared using IS operator` |
| `WHERE pk = AND`, `WHERE pk = WHERE`, `WHERE ORDER BY pk` | `... Unexpected operator`, `... Unexpected keyword` |
| an `IN` with more than 100 values | `The IN operator is provided with too many operands; number of operands: 101` |
| `INSERT INTO t VALUE {"pk": 'a'}`; an empty key in any map | `Tuple keys must be of type String. Actual type: Id under root at 1:22:4`; `Path component cannot be an empty string` |
| `UPDATE t REMOVE a, b`, `[1,]` | not well formed: a `REMOVE` for each path (`REMOVE a REMOVE b`), no comma at the end |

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
| `size(n)` of a number, a boolean or `NULL` in a condition or filter (`size(n) >= :zero`) | no value: the comparison is false (a number in round 6; the Developer Guide names no size of the others) | a size: true |
| arithmetic beyond 38 significant digits (also with a key attribute of an item the update creates: `1E+125 + sk`) | refused (rounds 6 and 7) | stored |
| `contains(b, :v)` of a binary value in a binary attribute that holds it (`b'\x01'` in `b'\x01\x02'`, or `b''`) | true (round 7) | false |
| another request with the `ClientRequestToken` of a cancelled transaction | `IdempotentParameterMismatchException` (round 7) | evaluated |
| `BETWEEN` with bounds of two types | refused (captured by dynoxide-rs, 2026-11-29) | false |
| the item collections of a transaction's condition checks, of several actions in one, of a delete that finds no item | each collection written to, once, also by a delete that finds no item; none of a condition check (run 6) | reported, once for each action, left out |
| a query filter on a key attribute, `<>` in a key condition, a key condition value of another type, an unknown `attribute_type` name, `BETWEEN` bounds in the wrong order | refused (round 7) | accepted |
| items over 400 KB with their local index entries (each entry the attributes it holds, so 409,552 bytes with a 50-byte `INCLUDE` entry are too many) | refused (round 1) | accepted |
| a map member with an empty name; a table key over its size limit in a transaction | refused (round 8) | accepted |
| a `BatchGetItem` of more than 1 MB of one partition | some keys unprocessed (round 8) | returns everything |
| `ConsumedCapacity` of `TransactWriteItems` and others | returned (API reference) | left out |
| the capacity of a transaction's update of a missing item that only removes (nothing stored by either) | two write units (round 7) | none |

Of PartiQL, `tests/integration/test_partiql_differential.py` leaves these out (its own `QUIRKS`; sources in
[PartiQL](#partiql-compared-by-generated-statements)):

| Statement | DynamoDB | MiniStack 1.6.4 |
| --- | --- | --- |
| reads and writes in one `BatchExecuteStatement` or `ExecuteTransaction`; an item named twice in one | refused | runs them |
| a `SELECT` in a transaction or batch that asks more than the primary key | refused | runs it |
| operands of the wrong type, `BETWEEN` bounds reversed or of two types, overlapping paths, an attribute selected twice | refused before anything is read | the condition fails first, or accepted |
| `pk IN ['a', 'a']`, `sk = 1 OR sk < 5` of one partition, a key compared with a value of another type | refused in a read by key | accepted |
| the same `IN` in a scan (`... AND size(pk) > 0`) | runs | refused |
| `pk = ? AND (a = 1 OR sk <> ?)` of a `SELECT`, and a scan with that or `NOT sk = ?` in an `OR` (`size(pk) > 0 AND (...)`) | runs (only `NOT sk = ?` beside `pk = ?` or `pk IN [...]` is refused) | refused |
| an `INSERT` with a parameter for the whole item, an empty string as a key in a `WHERE` clause (run 6) | refused | runs |
| `ORDER BY pk, sk` | sorts by both | refused: takes one key |
| `ORDER BY` without a `WHERE` clause that names the partition key, or by another attribute | refused | sorts |
| `ORDER BY pk` alone | each partition in descending order of the sort key | ascending |
| `INSERT` of a value of the wrong type for an index key | refused | the item exists first, or stored |
| `WHERE pk = ? AND sk = ? AND (a = 1 OR b = 2)` of an `UPDATE` or `DELETE` | runs | refused: no equality on the key |
| a missing attribute `IS NULL`, compared with another, or its `size()` | none of it | equal, `NULL`, a size |
| an index's nested attribute selected (`gs.x`), which the index holds | runs | refused |
| number literals (`12345678901234567890.123`) | 38 digits | rounded to floating point |
| `ConsumedCapacity` and the reasons of other statements of a cancelled transaction | returned | left out, or counted otherwise |

### Open questions

Run 6 answered what was open. Its answers leave these, and the next run of `scripts/probe_backends.py` asks all of them. Each names the facts that will
answer it (`scenario.fact`; `*` stands for any text), and `tests/unit/test_scripts.py` checks that the script records them.

Restores:

- Whether DynamoDB takes a restore as `PROVISIONED` with a capacity for each global index (`GlobalSecondaryIndexOverride`), as `restore_backup(billing=...)` sends it since run 6
  showed the refusal without, and whether the new table has that capacity and its indexes their entries: `restore_backups.as_provisioned`, `restore_backups.as_provisioned_items`.
  The request is made of what `DescribeBackup` says of the backup's billing and indexes: `restore_backups.describe_*`.
- How DynamoDB refuses an index that the backup lacks, or has with another key or projection: `restore_backups.index_unknown`, `restore_backups.index_of_another_*`. And whether an index
  that is not named is left out, also when none is: `restore_backups.index_left_out*`, `restore_backups.every_index_left_out*`. The in-memory backend follows the API reference, with a
  message of its own.
- Whether a restore as `PROVISIONED` needs a capacity also when the source table is provisioned already, as the message says, and whether the indexes keep theirs when only the
  table is given one: `restore_backups.provisioned_*`. The in-memory backend takes over the source's.

PartiQL:

- Whether `list_append(l, [?])` takes the parameter in its list, which `SET l = [?]` does not, and `if_not_exists(q, [?])`: `partiql_open.list_append_*`,
  `partiql_open.if_not_exists_of_parameter`. The in-memory backend takes it; MiniStack refuses it, and `list_append` altogether. Both take one in a condition (`l = [?]`, `m = {'x': ?}`): `partiql_open.list_of_parameter_*`,
  `partiql_open.map_of_parameter_compared`. Pass the whole list as a parameter (`list_append(l, ?)`) to be sure.
- Whether the values of the sort key count toward the 50 reads of a statement (`pk = 'a' AND sk IN [...]` of 51 keys, `pk IN [...] AND sk IN [...]` of 10 by 6): `partiql_open.reads_*`. The
  in-memory backend counts partition key values alone, as the documentation does, though DynamoDB reads, and charges, each key.
- An empty bound or prefix of a key (`sk > ''`, `begins_with(sk, '')`): `partiql_open.empty_bound_*`, `partiql_open.empty_prefix`. An empty binary key: `partiql_open.empty_binary_*`. An
  empty key of a `SELECT` in a transaction or a batch: `partiql_open.empty_key_*`. The in-memory backend takes the first and refuses the others, with the messages of the empty string.
- A map with a key given twice outside `INSERT` (`SET m = {'a': 1, 'a': 2}`), which keeps the last value in the in-memory backend: `partiql_open.set_map_key_twice*`,
  `partiql_open.map_key_twice_compared`.

Capacity and sizes:

- What a `SELECT` without a key costs of an index, and what a native `Scan` does of a small on-demand table: `partiql_open.units_select_of_*`, `partiql_open.units_scan_of_*`. 0.5 units in
  the in-memory backend. dynoxide-rs captured 2.0 for both.
- Whether a name behind a `#placeholder` counts toward the payload of a transaction as often as it is named, or once: `sizes.payload_updates_placeholder_used_*`.
- Which of the keys that `BatchGetItem` leaves cost something, 19 of 39 in run 6: `batch_get.60_items_by_quarter` asks four times, and says which items were read in each quarter of the
  hashes, which a storage partition of a new table holds; `batch_get.each_quarter_alone` asks for each quarter by itself, and `batch_get.one_partition` for 3 to 34 items of one partition
  key. The units above 37 for each item read are those of the keys left. The in-memory backend charges for each.

Tags:

- Whether the tags of `CreateTable` are refused like those of `TagResource`: `table_settings.create_tag_*`. The in-memory backend holds the tags of a new table to the same rules.
- Which characters a tag's value may hold, and which its key: `table_settings.tag_value_characters`, `table_settings.tag_key_characters`. The in-memory backend takes any character in a
  value.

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
