# Deployment

## Processes and clients

- Create one `Client` per process at startup and share it; it is safe to use from many tasks
  concurrently.
- Create clients *after* forking. Servers that fork workers (gunicorn, uvicorn `--workers`,
  multiprocessing, Celery prefork) must create the client in each worker. A client used before
  a fork refuses to work in the child process.
- Close the client at shutdown (`async with` or `await client.close()`) so buffered events reach
  hooks. dynamoxy also stops its runtime cleanly when the interpreter exits. A shutdown deadline
  (`asyncio.timeout()` around `close()`) is safe: a cancelled `close()` still closes the client,
  and raises the cancellation. A client entered with `async with` (or `__aenter__()`) whose block
  never ends and that is dropped without `close()` is collected with a `ResourceWarning`, and its
  event delivery task ends; entered again in a new event loop, it delivers events there.
- A process-wide default client (`dynamoxy.set_default_client(client)`, for model calls without
  a client) is set in each worker after the fork, like the client itself, and cleared
  (`set_default_client(None)`) where the client is closed: model calls without a client then raise
  `RuntimeError` before any I/O, not `ShutdownError`.
- Any asyncio event loop works, including [uvloop](https://github.com/MagicStack/uvloop) (which
  uvicorn picks when it is installed): dynamoxy's test suite runs on both, against the in-memory
  backend and an emulator.
- AWS Lambda: create the client at module level and reuse it across invocations; dynamoxy
  connects lazily on first use. Connections idle for longer than `connection_idle_timeout`
  (30 s) are closed rather than reused, so the first call after a long-frozen environment opens
  a new connection instead of failing on one the network dropped. Setting it as the default
  client (`set_default_client()`) at module level, next to its creation, is fine there. A
  handler that runs `asyncio.run()` per invocation should `await client.wait_for_hooks()` before
  it returns when the client has async event hooks: the end of `asyncio.run()` cancels hooks
  still running (an `operation.failed` hook that writes an audit item), and dynamoxy logs a
  warning for each.
- A network path that dies without a word (a NAT gateway or firewall that forgot the connections, a
  failover) shows only by timeouts: each attempt that times out drops the connection it used, and
  the rest of the pool is closed once idle for `connection_idle_timeout`. A shorter one, and a
  shorter attempt `timeout`, recover sooner.
- Bound a Lambda invocation (or any request with a deadline) by the time it has: an attempt
  `timeout` of a second or two, `RetryPolicy(total_timeout=...)` below the time the caller waits
  (API Gateway gives up after 29 s; the function's own timeout), and a `dynamoxy.deadline()` of
  `context.get_remaining_time_in_millis() / 1000` minus a margin around the handler's work. The
  margin holds the time to answer and a call's `total_timeout`, since a write cut at the deadline is
  settled by a read after it. Its calls end by then as `total_timeout` ends them, so a write cut
  by it raises `WriteOutcomeUnknownError` after dynamoxy settled what it could, rather than a
  cancellation that leaves the outcome open (errors and retries, Timeouts): answer an unknown
  outcome as 504, not as a failure the client can retry blindly. [A Lambda handler](#a-lambda-handler) shows all of it.
- Python 3.12 and later warn (`DeprecationWarning: ... is multi-threaded, use of fork() may lead
  to deadlocks`) when a process forks after its first dynamoxy call, which starts the runtime's
  threads. Fork before the first call, or use the `spawn` or `forkserver` start method of
  `multiprocessing`; either way, the child creates its own client.
- Several threads may share one client, each with its own event loop: the first calls of loops
  that start at once connect it once.

## Synchronous callers

dynamoxy's API is async. Code without an event loop of its own (a script, a CLI, a Lambda
handler, a WSGI view) runs its calls in one:

- `asyncio.run(main())` per invocation, with one module-level client: the client works across
  event loops in one process, so each invocation may run in a new loop.
- For many small calls, keep one loop with `asyncio.Runner`
  (`runner.run(users.get(User.user_id.eq("u1")))`) and close it, and the client
  (`runner.run(client.close())`), at exit.
- `asyncio.run()` raises inside a running loop (async code, Jupyter): there, `await` the call,
  or run the sync code in a thread (`await asyncio.to_thread(...)`), which then has no loop.

## A Lambda handler

A function that answers requests, with the time it has:

<!-- example: setup
import dynamoxy


class Job(dynamoxy.Model, table="jobs"):
    job_id: dynamoxy.Attr[str] = dynamoxy.partition_key()
    payload: dynamoxy.Attr[str]


class Context:
    def get_remaining_time_in_millis(self) -> int:
        return 10_000


async def create_jobs() -> None:
    async with dynamoxy.Client() as admin:
        await admin.create_tables(Job)
-->

```python
import asyncio
from collections.abc import Mapping
from typing import Protocol

import dynamoxy


class LambdaContext(Protocol):
    def get_remaining_time_in_millis(self) -> int: ...


CALL_LIMIT = 3.0  # seconds for one call, its retries included
client = dynamoxy.Client(timeout=1, retry=dynamoxy.RetryPolicy(total_timeout=CALL_LIMIT))  # once per process
jobs = client.model(Job)


async def enqueue(event: Mapping[str, str]) -> dict[str, object]:
    job = Job(job_id=event["job_id"], payload=event["payload"])
    try:
        await jobs.create(job)
    except dynamoxy.ItemAlreadyExistsError:  # the caller sent the request again, or uses the id for another job
        stored = await jobs.get_or_raise(Job.job_id.eq(job.job_id), consistent=True)
        if stored.payload != job.payload:
            return {"statusCode": 409, "body": "this id names another job"}
    return {"statusCode": 200, "body": job.job_id}


def handler(event: Mapping[str, str], context: LambdaContext) -> dict[str, object]:
    async def bounded() -> dict[str, object]:
        # The read that settles a cut write may take CALL_LIMIT more; the last half second is for the answer.
        with dynamoxy.deadline(context.get_remaining_time_in_millis() / 1000 - CALL_LIMIT - 0.5):
            return await enqueue(event)

    try:
        return asyncio.run(bounded())  # one loop per invocation; the client outlives it
    except dynamoxy.ValidationError:
        return {"statusCode": 400, "body": "invalid request"}
    except dynamoxy.WriteOutcomeUnknownError:
        return {"statusCode": 504, "body": "it may have been made: send the same request again"}
    except dynamoxy.DynamoxyError as error:
        if not error.retryable:
            raise  # a bug or a misconfiguration: Lambda reports it
        return {"statusCode": 503, "body": "try again later"}
```

<!-- example: setup
await create_jobs()
for _ in range(2):  # sent twice
    answer = await asyncio.to_thread(handler, {"job_id": "j1", "payload": "x"}, Context())
    assert answer == {"statusCode": 200, "body": "j1"}
other = await asyncio.to_thread(handler, {"job_id": "j1", "payload": "y"}, Context())
assert other["statusCode"] == 409
-->

A function with a short timeout has no 3.5 seconds to spare: choose a smaller `total_timeout`. A client without a `total_timeout` leaves half of the time.
A handler that works for minutes stops taking up new work well before the deadline, rather than be cut by it.

## Connections and concurrency

A client has at most `max_connections` requests in flight (128 by default), and so about that
many HTTP connections: hyper opens a connection only when no idle one is free, and each carries
one request at a time. More calls at once wait for a slot, in the order they came, for at most
the attempt's `timeout` (then a retryable `TransportError` that sent nothing, or the error a
retry was for) and never past `RetryPolicy(total_timeout=...)`; the wait counts in the call's
duration, and a wait of 100 ms or longer, or one that gets no slot, emits `request.queued` (`wait_ms`). Measured against an emulator, 500 concurrent calls
opened 500 sockets without a limit, and 128 with the default.

- Frequent `request.queued` events mean the process sends more at once than its limit: raise
  `max_connections`, or spread the load over more processes. Each connection to AWS costs a TLS
  handshake and a file descriptor.
- Several processes on one host each have their own limit: size it so that their sum stays
  within the host's file descriptors (`ulimit -n`).
- `max_connections=None` removes the limit, as before; a burst then opens as many
  connections as it has calls.

### Worker threads

Two to four threads per process (one per CPU) do the I/O of all its clients outside the GIL: HTTP,
TLS, signing and JSON. `DYNAMOXY_WORKER_THREADS` sets another number, read at the process's first
call. The default suits most services, and with one CPU the number makes no difference. Measured
against a local server on two CPUs, per call of the whole process:

| | 1 worker | 2 workers | 4 workers |
| --- | --- | --- | --- |
| `GetItem`, one call at a time: CPU | 119 µs | 129 µs | 129 µs |
| `GetItem`, 100 at once: calls per second | 21,300 | 25,800 | 31,400 |
| `Query` of 100 items, 100 at once: pages per second | 2,300 | 3,300 | 3,700 |

- Set it to `1` where calls come one after another and CPU time is what limits them, such as an
  AWS Lambda function with a fraction of a CPU (the default is at least 2 there as well): each
  call wakes one thread less, about 8% of a small call's CPU.
- Leave it for services with concurrent calls: with one worker, their responses wait for each other.
- In the shell or the function's configuration, not in Python code after the first call.

## Credentials

Without `credentials=`, dynamoxy uses the AWS SDK's default credential chain, the same one the AWS
CLI and the other AWS SDKs use. The first source that provides credentials wins:

1. Environment variables: `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY` and, for temporary
   credentials, `AWS_SESSION_TOKEN`.
2. The shared files `~/.aws/credentials` and `~/.aws/config`, for the profile given as
   `profile=`, else `AWS_PROFILE`, else `default`. Profiles can use SSO, `credential_process` or
   `role_arn` (assume role).
3. A web identity token: `AWS_WEB_IDENTITY_TOKEN_FILE` with `AWS_ROLE_ARN` (EKS IRSA).
4. Container credentials: ECS task roles and EKS Pod Identity
   (`AWS_CONTAINER_CREDENTIALS_RELATIVE_URI`, `AWS_CONTAINER_CREDENTIALS_FULL_URI`).
5. The EC2 instance metadata service (instance profiles).

AWS Lambda provides the function role's credentials through the environment variables of step 1.

<!-- example: setup
import dynamoxy

access_key_id, secret_access_key = "AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY"
-->

```python
dynamoxy.Client(region="eu-west-1")  # the default chain
dynamoxy.Client(profile="dev")       # the "dev" profile in step 2
dynamoxy.Client(credentials=dynamoxy.Credentials(access_key_id, secret_access_key))  # no chain
```

- `credentials=` replaces the chain: no other source is consulted.
- `profile=` only selects the profile of step 2. Environment variables still come first: with
  `AWS_ACCESS_KEY_ID` and `AWS_SECRET_ACCESS_KEY` set, `profile="dev"` does not change the
  credentials, and its calls go to the account of those keys.
- Credentials are resolved on the first request, not when the client is created or connects. A
  `profile=` that does not exist provides none, and the chain goes on: on a host with a role, calls use
  the role's credentials. When no source provides any, the first request raises `CredentialsError`
  (not `.retryable`).

Use roles (instance profiles, ECS task roles, IRSA, Lambda roles) rather than static keys.

### Credentials in production

Credentials of roles expire, and dynamoxy renews them ([ADR 0063](../adr/0063-credentials-are-renewed-ahead-by-no-call.md)):

- **Well ahead**: 15 minutes before they expire, or halfway when they last less than 30 minutes. A call
  starts the load and goes on without waiting for it. An idle client loads nothing; its next call after the expiry
  waits for new ones.
- **An outage of the source is not one of your calls.** While the credentials in hand are valid, calls use them and the
  load is tried again every few seconds, up to a minute apart. Once they have expired, calls wait, retry like
  any transient failure, and raise a `CredentialsError` that is `.retryable` and names the source. Credentials of
  EC2 instance roles are used past their expiry while the metadata service is down.
- **You are told before calls fail.** The first failed renewal emits `credentials.renewal_failed` (a warning in the log of
  `dynamoxy.credentials`), then at most one a minute while it lasts: `source` (`environment`, `profile`, `web_identity`, `container`
  or `instance`), `error` (which service, and what happened, without anything it answered), `failures` in a row, and
  `expires_in_s`, the seconds until calls start to fail, unless the credentials do not expire. `credentials.recovered` ends it. One warning may be
  a blip; alert when `int(event.fields["expires_in_s"])` is below 300 (the core's fields are text), when there is no such field, or when they keep coming. An idle client loads nothing, so it reports nothing, and an
  application's first calls that find no credentials raise their `CredentialsError` instead.
- **When DynamoDB refuses them** (`ExpiredTokenException`, `UnrecognizedClientException`: a revoked session, rotated keys),
  the client loads them again and sends the request once more. So keys that a tool rotates in `~/.aws/credentials` are
  picked up without a restart. When their source is down, that call raises its `CredentialsError`, which is `.retryable`,
  and other calls go on. A second refusal raises `AccessDeniedError`; while DynamoDB
  refuses everything, the source is asked again after 10 seconds, then less often, down to once a minute. Static `credentials=` cannot be
  loaded again: create a new client.
- **A client stays who it is.** It keeps the environment that it connected in (its first call, or `connect()`), and its renewals take
  only what is renewed in place: keys and tokens in files, and the answers of the source. Changing `AWS_PROFILE`,
  `AWS_ROLE_ARN` or `AWS_ACCESS_KEY_ID` in `os.environ` changes new clients only, so a process can have clients of several
  accounts; `profile=` says it more clearly. When a profile names another role, or credentials would now come from another
  source or account, the client goes on with those in hand, and after their expiry raises a `CredentialsError` that says so. Restart, or create a
  new client, to change who the application is.
- **A slow first load** counts against the first call's `timeout`. Load the credentials before you serve
  traffic, with a cheap read at startup, when their source takes long.
- **Proxies**: with `HTTPS_PROXY` (`HTTP_PROXY` is for `http://` endpoints only), credential requests to the container and instance metadata addresses and to
  `localhost` never go to the proxy; those to STS and SSO, and every DynamoDB request, do, unless `NO_PROXY` names them.
- **`credential_process`** has 30 seconds. Give the command a timeout of its own: one that hangs blocks no call
  longer than its `timeout`, but it is not killed.
  It runs with the `AWS_*` variables that select credentials, `HOME` and `USERPROFILE` as they were when the client connected. On Windows,
  and when a variable that holds a secret changed, that cannot be arranged: after a change of one of these, the client cannot renew.

`CredentialsError` messages say what failed and what to do, and leave out what the source answered or printed,
except a refusal of STS or SSO that names users, roles or times.

## Region

The region comes from `region=`, else `AWS_REGION`, else `AWS_DEFAULT_REGION`, else the `region`
of the selected profile in `~/.aws/config`, else the EC2 instance metadata service. When none is
found, connecting (the first call, or `async with`) raises `ConfigurationError`, unless
`endpoint_url` is set: then `us-east-1` is used, which local endpoints such as DynamoDB Local and
MiniStack ignore.

## Environments sharing an account

Several environments (developers, QA, staging) can share one AWS account and region with
`table_prefix=`: models keep their logical names (`table="users"`) and the client adds the
prefix, so `Client(table_prefix="qa-1-")` uses `qa-1-users`. Read the prefix from your settings:

<!-- example: setup
from dataclasses import dataclass


@dataclass
class Settings:
    table_prefix: str = "dev-alice-"


settings = Settings()
-->

```python
dynamoxy.Client(table_prefix=settings.table_prefix)  # e.g. APP_TABLE_PREFIX="dev-alice-"
```

- The prefix applies to repositories, `client.table()`, batches, transactions and
  `create_tables()` / `ensure_tables()`, so each environment creates and uses its own tables.
- `table_names={"users": "shared-users"}` maps single logical names; these names are used as
  given, without the prefix.
- Separate the environments in IAM too: grant each one only `arn:...:table/qa-1-*` (indexes
  included).

## IAM permissions

Grant the actions you use on the table ARNs and `arn:...:table/<name>/index/*`:

| Feature | Actions |
| --- | --- |
| Reads | `dynamodb:GetItem`, `Query`, `Scan`, `BatchGetItem`, `ConditionCheckItem` |
| Writes | `dynamodb:PutItem`, `UpdateItem`, `DeleteItem`, `BatchWriteItem`, and `GetItem`: model writes and `client.transaction()` commits read the item to settle an unknown outcome, and updates with a token or of a unique field to return it. `DescribeTable` lets `Table.batch_write()` refuse two writes of one key in different requests |
| Transactions and unique attributes | `dynamodb:TransactWriteItems` is not a separate IAM action: grant the item actions above (and `ConditionCheckItem`) |
| PartiQL | `dynamodb:PartiQLSelect`, `PartiQLInsert`, `PartiQLUpdate`, `PartiQLDelete` |
| `ensure_tables()` and admin | `dynamodb:DescribeTable`, `CreateTable`, `UpdateTable`, `DeleteTable`, `UpdateTimeToLive`, `DescribeTimeToLive`, `ListTables`, `TagResource`, `UntagResource`, `ListTagsOfResource` |
| Backups | `dynamodb:CreateBackup`, `ListBackups`, `DeleteBackup`, `RestoreTableFromBackup`, `DescribeBackup` (`restore_backup()` with provisioned `billing=`), `UpdateContinuousBackups`, `DescribeContinuousBackups`, `RestoreTableToPointInTime`, and `DescribeTable` to wait for a restore |

Grant them on the service's own tables and indexes only, and keep the admin actions for deploy
roles ([Security](security.md) lists what else an application must do).

Fine-grained access control (`dynamodb:LeadingKeys`) works with dynamoxy's key templates:
note that unique guard items live under `_unique#...` partition keys.

## Limits to design for

| Limit | Value |
| --- | --- |
| Item size | 400 KB (attribute names count), together with its entries in the table's local indexes |
| Partition key / sort key | 2048 / 1024 bytes |
| Query/Scan page | 1 MB read before filtering |
| Transaction | 100 operations, 4 MB written (or read), each item once |
| BatchWriteItem / BatchGetItem | 25 / 100 per request (dynamoxy chunks) |
| Numbers | 38 significant digits, magnitude 1E-130 to 1E+126 |
| Nested values (lists and maps) | 32 levels (deeper values raise `ValidationError` before any request) |
| Expressions | 4 KB per expression, 300 operators/functions |
| Local index item collection | 10 GB per partition key value |
| Partition throughput | about 3000 RCU and 1000 WCU per second |

## Global tables

dynamoxy's guarantees hold within one Region. A [global table](https://docs.aws.amazon.com/amazondynamodb/latest/developerguide/GlobalTables.html)
replicates between Regions in one of two modes, and each changes what holds:

- **Multi-Region eventual consistency (MREC)**, the default: transactions are atomic only in the
  Region where they run, and concurrent writes in two Regions resolve as last writer wins. Unique
  values and versions are checked per Region: two Regions can each accept the same email, or each
  a `save()` of the same version, and one write silently wins once they replicate. Route the
  writes of a key (an account, a tenant) to one home Region, and read the others' data as
  eventually consistent.
- **Multi-Region strong consistency (MRSC)**: no transactions, no Time to Live and no local
  secondary indexes. Writes of models with `unique=True` fields (transactions with their guard
  items), `client.transaction()`, `ensure_tables()` of models with `ttl()` fields and models with
  local indexes fail there with DynamoDB's error. A write that meets a write of the
  same item in another Region fails with `ReplicatedWriteConflictException`, which applied
  nothing: dynamoxy retries it like a transaction conflict, every write included, and raises
  `ReplicatedWriteConflictError` when its attempts run out.

## Costs

- On-demand tables bill per request unit; provisioned tables per capacity unit-hour.
- Writes: 1 WCU per KB; transactional writes and unique-attribute writes cost 2x on the table;
  every index that receives the item costs its own write, not doubled in a transaction.
- Reads: 0.5 RCU per 4 KB eventually consistent, 1 RCU consistent, 2 RCU transactional.
- Filters and projections do not reduce read costs; key design does.
- Measure with `dynamoxy.collect()` in tests and staging, and `dynamoxy.consumed_capacity` in
  production metrics.

## Production checklist

- [ ] Tables managed by infrastructure as code (or `ensure_tables()` in a deploy step), with
      point-in-time recovery and deletion protection enabled.
- [ ] One client per process, created after fork, closed at shutdown.
- [ ] Retry policy and timeouts fit your latency budget: `RetryPolicy(total_timeout=...)` bounds
      a call's attempts and delays together (see
      [timeouts](errors-and-retries.md#timeouts)), and `dynamoxy.deadline()` bounds the calls
      of a request, rather than `asyncio.timeout()` around them.
- [ ] Logging of `dynamoxy.*` at `INFO` (or `WARNING`) with structured output; alerts on
      `request.gave_up`, `operation.failed` and `credentials.renewal_failed`.
- [ ] OpenTelemetry configured, if you use tracing.
- [ ] Every access pattern served by a key or index (no scans on request paths).
- [ ] Hot keys spread (write sharding) where traffic concentrates.
- [ ] Unique values and versions used where invariants matter.
