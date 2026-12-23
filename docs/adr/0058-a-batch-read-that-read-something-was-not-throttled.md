# 0058: A batch read that read something was not throttled

Status: Accepted (amends [0033](0033-a-retry-budget-and-longer-backoff-for-throttling.md))

## Context

`BatchGetItem` returns keys unprocessed for several reasons, and does not say which: the table or a
partition is throttled, the response reached 16 MB, or, as AWS's API reference says, "more than 1MB per
partition is requested". dynamoxy knew the 16 MB limit by the size of the response, and took everything
else for throttling: a round of `batch_max_rounds=8`, then a wait of up to 1, 2, 4, ... 20 seconds. A read of
100 items of 200 KB in one partition got 5 or 6 of them a round, and failed after 28 seconds with
`UnprocessedItemsError`, on a table that nobody else used.

The limit was first known from the documentation alone. Measured in eu-north-1 on 2026-12-23
([docs/parity](../parity/README.md), round 8), it counts what a projection leaves out, returns the item that crosses
it, and applies to groups of a partition's keys, 16 by all the answers: 30 items of 100 KB come back as 22 and 8
unprocessed keys. Which keys are left is arbitrary, and each costs what a missing item does.

## Options

1. **Compare the response with 1 MB instead of 16 MB.** Enough for whole items. With a projection the
   response is small whatever was read, so such reads would still fail.
2. **Never wait after a partial answer.** A request for 30 small items of one table and some of a throttled
   one would be sent again at once.
3. **Ask whether the round made progress.** A request that read some of its keys leaves fewer for the next.

## Decision

Option 3, with option 1 to save the wait where the reason is clear. After a request that leaves keys:

- it read none of them: a round of `batch_max_rounds`, with the backoff after throttling, as before;
- it read some, and returned more than 1 MB less the size of an item: the rest is requested at once;
- it read some, and returned less: the rest is requested after the delay of a first retry (`base_delay`,
  at least 10 ms), and no round is counted.

A key read counts whether or not its item exists.

## Consequences

- Rounds with progress end by themselves: each leaves fewer of a request's 100 keys or less.
- A table that is throttled beside one that is not gets one request early, reads nothing, and backs off from there.
  One that lets a few keys through each time is asked again sooner than before, for as long as it does.
- `batch_max_rounds=1` still sends another request after one that read some of its keys. `total_timeout` and
  `dynamoxy.deadline()` bound the whole batch.
- The in-memory backend stops as DynamoDB does, after more than 1 MB of each 16 keys of a partition key value. It leaves
  the last of them, so that tests get the same answer every time.
- A batch of many large items of one partition pays 0.5 read units (1 consistent) for each key it has to ask for again.
- Batch writes are unchanged: DynamoDB leaves writes for throttling, and a request's size is checked as a whole.
