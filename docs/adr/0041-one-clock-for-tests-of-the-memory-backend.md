# 0041: One clock for tests of the memory backend

Status: Accepted

## Context

Tests that control time saw two clocks (issue #192). `created_at()`, `updated_at()` and the
application's TTL values come from Python (`datetime.now(UTC)`), which time-machine and freezegun
patch, while the in-memory backend read the system clock in Rust: `testing.purge_expired()`
without `at=` purged by the real time, idempotency tokens of transactions expired after ten minutes
of real time, and point-in-time recovery, the hourly limit of Time to Live changes and creation
times followed it too. A frozen test could purge or keep an item by the wrong clock, and "a token
repeated after ten minutes is a new transaction" could not be tested without waiting.

The Rust core cannot read Python's patched clock: calling into Python from the core's threads is
ruled out (docs/architecture.md), and patching libraries do not reach `SystemTime::now()`.

## Decision

* The memory backend has a clock of its own (`MemoryBackend::set_time`, `advance_time`, `time`),
  read by every time it keeps: Time to Live purges, token lifetimes, point-in-time recovery and its
  history, the hourly Time to Live limit, creation and backup times, stream labels. By default it is
  the system clock; `set_time(at)` stops it at `at`, `advance_time(seconds)` moves it (a stopped
  clock stays stopped, a running one keeps running with the offset), `set_time(None)` returns it to
  the system clock, and so do `clear()` and `reset()`, so a test that sets it leaves no stopped
  clock to the next test sharing the store.
* Python exposes it as `MemoryStore.set_time()`, `advance_time()`, `time()` and
  `time_controlled`, and as `testing.set_time(target, at)`, `testing.advance_time(target, seconds)`
  and `testing.store_time(target)` for clients and stores.
* While a test controls the store's clock, models of clients of that store take their automatic
  timestamps (`created_at()`, `updated_at()`) from it, so one call controls both sides without a
  third-party library. Otherwise they read `datetime.now(UTC)` as before.
* `testing.purge_expired()` without `at=` purges by the store's clock when a test controls it, and
  else by Python's `time.time()`, so it follows time-machine and freezegun as model timestamps do.

We did not add a `Client(clock=...)` option: the store's clock covers the memory backend, where
tests control time, and a production client has no use for a clock other than the system's.

## Consequences

* A test that freezes time with time-machine and relies on token lifetimes or point-in-time
  recovery windows still sees the system clock in the backend: it uses `testing.set_time()`.
* The memory backend's behaviour is unchanged for tests that do not set the clock.
