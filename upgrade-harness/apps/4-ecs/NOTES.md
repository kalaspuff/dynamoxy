# Notes: the ledger service on dynamoxy 0.9.1

Read: the whole of `given/GUIDE.md` first, then `given/README.md`. Later I read the installed
package in three places, each noted below: `testing.py` (fault injection signatures and the
error-code shortcuts), the docstrings of `client.py` (credentials, `deadline()`, `close()`) and the
event kinds in `events.py`. For credentials I also ran the client against a local container
endpoint and a MiniStack binary from the venv, and read MiniStack's `app.py` for its port variable.

## Where the guide did not tell me what I needed

1. **How to make credentials fail in a test.** The testing section (16) covers faults on the
   memory store, but nothing makes `CredentialsError` or an expiring credential. Guessed: a fault
   with an error code would do it. Wrong: `inject_fault(error="access_denied")` gives
   `AccessDeniedError`, not a credentials error. What works: a real `Client` with
   `AWS_CONTAINER_CREDENTIALS_FULL_URI` pointing at a port with nothing on it, and no keys, gives
   `CredentialsError` with `retryable=True` after about a second (nothing is sent). For renewal
   failing while calls still work, a local HTTP server issues credentials with an `Expiration`
   and then answers 500. Tests: `tests/test_api.py` and `tests/test_credentials_e2e.py`.
2. **When `credentials.renewal_failed` comes.** The guide says to alert on it with
   `expires_in_s`. It did not say how often it comes. Observed with a 30 s lifetime (issued at
   t=3): the first renewal attempt was at t=20.7, with `expires_in_s=12`, and the event came once
   for the whole episode (`failures=1`), though calls failed for another 30 s. So the watch must
   count down to the expiry itself. The fields are strings; the guide's `int(...)` is right.
   `expires_in_s` is whole seconds, so the expiry the watch computes can be up to a second early.
3. **Calls right after expiry are slow.** Observed: calls succeeded until the expiry (t=32.8),
   then the first call started after it failed only at t=49.1, after the SDK's retries. The guide
   says CredentialsError is retryable when the source is slow, but not how long a call waits. This
   is why every request runs under `deadline()`.
4. **The guide's `deadline()` settles a cut write for "as long again".** So inside a 2 s budget I
   chose `database_deadline_s=0.9` and kept `asyncio.timeout(2.0)` as the ceiling. A cancelled
   call is not settled by dynamoxy (guide, section 13), so for payments the caller's retry with the
   same id is the settlement, and the record in the transaction makes it safe.
5. **Reasons of a cancelled transaction.** Found by experiment: a missing target of
   `tx.update(..., condition=...exists())` is reason code `ConditionalCheckFailed` with error
   `ItemNotFoundError`; a conflict is `TransactionConflict`; the rest are `None`. The guide shows
   the codes but not this case. I did not test an update without the `exists()` condition.
6. **Lost answers of transactions.** With `lose_response` once, the commit posted and the retry
   gave a clean result (`POSTED`). With it on every call, dynamoxy raised `WriteOutcomeUnknownError`
   after four attempts. The guide says a commit that puts a model item is settled; I did not
   confirm that for this case, so my code does not depend on it: it reads the payment record.
7. **MiniStack.** The guide says "point it at an emulator" but not how to start one. It is in the
   venv as `ministack`, port from `GATEWAY_PORT` (read in its `app.py`), host from `MINISTACK_HOST`.
   The test starts it on a free port and kills its process group.
8. **`start()`'s table check.** The guide's `ensure_tables()` is not for production, and it does not
   say which call proves a table is reachable. I used `describe()` (`DescribeTable`, which the IAM
   list has). The task role needs `DescribeTable` on the three tables.

## Decisions

Failures and repeated calls (payments):

- **Same id, same content, again** (also after a lost answer): 200 with `replayed: true`. The
  record is the payment item, created in the same transaction as the balance moves, so it cannot
  be made twice. A first answer that followed a lost one is also `replayed: true`; that is what
  the caller can know.
- **Same id, other content:** 409. Checked against the stored record, not the request.
- **Not enough money:** 402, and only when a consistent read shows the paying account below the
  amount. If the read shows enough (another payment credited the account in between), the answer
  is 503 with a retry. Under concurrency the 402 is therefore not always the first answer.
- **Unknown account:** 404. The brief lists 200, 402, 409 and 503 only; a missing account is my
  addition, and it names which side was missing without its id.
- **A write whose outcome is unknown, or a retryable failure:** 503 with `Retry-After: 1`, unless
  the record is already there, which answers 200 or 409. A retry of the same id is always safe.
- **A transaction conflict** that every attempt meets: 503 (not a refusal).
- **Non-retryable failures** (a permission missing, a bug): 500, logged with a traceback.
- **Bad input** (a name of the wrong form, a zero or fractional-cent amount, the same account
  twice, a missing field, an amount that is not text): 400, before any call.

Time and credentials:

- Each request: `asyncio.timeout(2.0)` around everything, `dynamoxy.deadline(0.9)` for DynamoDB.
  A cut request answers 503 and logs the budget or the DynamoxyError text, which holds no values.
- Alerts: `warning` at the first `credentials.renewal_failed`, `critical` once the expiry is less
  than 600 s away, `resolved` on `credentials.recovered`. Each is sent once per episode; a page
  that raises is retried on the next tick. The timer runs without requests, and pages go through
  `asyncio.to_thread`, so a slow page does not block the loop.
- Liveness: 200 unless stopped or a timer task died. It does not depend on DynamoDB or on
  credentials, so a credentials outage does not make ECS restart the tasks.
- Readiness: 503 while draining; 503 when the credentials in hand have expired and renewal has not
  recovered; 503 when the table check has failed for more than 10 s. A renewal that fails while
  the credentials still work leaves the task ready, and the reason says how long is left.
- Stop: readiness goes 503 at once; running requests get up to 20 s; the timers stop; the client
  gets 5 s to close. 25 s in all, of the 30 s ECS gives. Settings refuse a total above 25 s.

Open points, not settled here:

- If credentials expire without any `credentials.renewal_failed` event, there is no page. Readiness
  still goes 503 after the table check's grace, so the load balancer sees it, but nothing pages.
- Tasks whose credentials expire together all go unready together. That is the brief's rule (a
  task that cannot do its work gets no requests). Whether the load balancer then routes anyway
  depends on its own settings; I did not check that.
- The end-to-end test takes about 31 s, since it uses a 30 s credential lifetime. I did not try
  shorter lifetimes, so I do not know how short it can be made.
