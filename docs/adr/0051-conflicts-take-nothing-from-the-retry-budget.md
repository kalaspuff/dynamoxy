# 0051: Conflicts take nothing from the retry budget

Status: Accepted (amends [0033](0033-a-retry-budget-and-longer-backoff-for-throttling.md) and [0038](0038-classify-clock-skew-limits-and-replicated-write-conflicts.md))

## Context

A retry after a transaction conflict took 14 tokens of the client-wide retry budget, as a retry after
a server error does. About 35 conflict retries on one popular item emptied it, and then no call of
the client retried, also calls on other items (#411). Two of four agents that built applications from
the guides ran into it.

The budget keeps an outage, or a table at its limit, from getting every call `max_attempts` times. A
conflict is neither: DynamoDB answered, applied nothing, and spoke of one item that others write too.
But retries without a budget could make the contention on that item worse, so the options were
measured: conflicts as before (*shared*), at a throttling retry's 5 tokens (*cheap*), with a budget
of their own of the same size (*own*), and without tokens (*free*).

Neither the memory backend nor MiniStack refuses concurrent writes, since each runs one request at a
time. The measurement put DynamoDB's rule in front of both: a transaction holds its items for 10 ms,
and other writes of them are refused meanwhile. The load arrived at a fixed rate whatever the answers
(150 transactions and 30 versioned updates a second on one item that can take about 100), next to 150
calls a second on other items, 2% of whose attempts failed with a 500 or throttling; the policy was the
default one. Each cell has the memory backend first, then MiniStack 1.6.4.

| | shared | own | free |
| --- | --- | --- | --- |
| calls on other items that succeed | 99.1%, 99.2% | 100%, 100% | 100%, 100% |
| transactions on the hot item that succeed | 43%, 33% | 43%, 31% | 57%, 44% |
| attempts per transaction | 1.2, 1.2 | 1.2, 1.2 | 3.1, 3.3 |
| attempts per transaction that succeeds | 2.7, 3.6 | 2.7, 3.8 | 5.4, 7.5 |
| transactions on the hot item, p99 | 0.2 s, 0.5 s | 0.3 s, 0.3 s | 1.0 s, 2.2 s |
| versioned updates of the hot item that succeed (5 reloads) | 37%, 17% | 38%, 19% | 17%, 11% |
| requests a second on the hot item | 253, 268 | 256, 269 | 684, 709 |
| transactions on ten quiet items next to it that succeed | 96%, 97% | 97%, 97% | 100%, 100% |
| 300 transactions at once on three items that succeed | 8%, 7% | 9%, 7% | 32%, 24% |
| attempts per call on other items, 60% of all attempts failing with a 500 | 1.04, 1.05 | 1.05, 1.08 | 1.05, 1.06 |
| attempts per call on other items, 60% of all attempts throttled | 1.09, 1.15 | 1.10, 1.17 | 1.09, 1.15 |

*Cheap* only moves the point at which the budget is empty: 98.6% of the calls on other items
succeeded with it, fewer than with *shared*. Transactions that each write three of six hot items,
where a refused one holds the other two for a while, did not collapse without tokens either: 59% and
38% succeeded, against 49% and 33% with *shared*. Transactions that hold their items for 25 ms gave
the same order (memory backend only).

## Decision

* A retry after a conflict takes no tokens, also when the budget is empty: `TransactionConflictException`,
  a transaction canceled only by conflicts, and `ReplicatedWriteConflictException`
  (`ServiceError::is_conflict`). `max_attempts`, the backoff from `base_delay`, `total_timeout` and
  `dynamoxy.deadline()` bound it.
* A transaction canceled by conflicts and throttling together is throttling, as
  [0040](0040-how-long-a-call-takes-with-the-defaults.md) decided: 5 tokens and the longer backoff. So
  the budget still bounds what a table at its limit gets.
* `TransactionInProgressException` keeps its 14 tokens. It answers a token whose first request still
  runs, which follows a timeout rather than another writer.
* A call that succeeds after retries gives back the tokens of its last retry that took any. A conflict
  after a throttled attempt would otherwise keep the throttled attempt's tokens.
* No budget of their own for conflicts. It protects the other calls as well, but one hot item then
  stops the retries of every other item's conflicts, which is the same mistake on a smaller scale,
  and one more number to explain.

## Consequences

* A hot item gets up to `max_attempts` times its writes, 2.7 times as many as before in the
  measurement, for a third more transactions done. The refused ones use write capacity too, and may
  get the item's partition throttled; the budget bounds the retries from there.
* Transactions win over versioned updates of the same item, which lose their race more often while
  more transactions get through.
* With the defaults, most of a burst on one item still fails: four attempts wait 0.35 s at most.
  `max_attempts=8` let 99% of the burst above succeed, with half of them done after 0.6 s and the last
  ones after 7 s. More writes than the item can take fail whatever the policy: the guides say how
  an application spreads or queues them.
* `request.gave_up` says `max_attempts` for these calls, where it said `retry_budget`.
