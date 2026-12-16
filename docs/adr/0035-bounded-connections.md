# 0035: A client bounds its requests in flight and HTTP connections (`max_connections`)

Status: Accepted (amends [0002](0002-aws-sdk-transport-own-retries.md): dynamoxy builds the SDK's HTTP client and its pool), amended by [0040](0040-how-long-a-call-takes-with-the-defaults.md)

## Context

Invariant 3 of the architecture says everything is bounded, but nothing bounded how many
requests a client had in flight: the AWS adapter set only a connect timeout, and the SDK's HTTP
client (hyper-util's legacy pool) kept its defaults: no limit on connections, idle connections
kept for 90 seconds, no TCP keepalive. Against MiniStack, 500 concurrent calls opened 500 sockets,
which stayed open. Against AWS every new connection also costs a TLS handshake, and a burst can
exhaust the process's file descriptors (issue #172).

hyper-util's pool has no limit on connections, only on idle ones (`pool_max_idle_per_host`), and
the SDK's HTTP client builder offers no TCP keepalive.

## Decision

* `Client(max_connections=128)`: the core client holds a semaphore of that many slots. Each
  attempt takes a slot before its timer starts and gives it back when it ends, on both backends.
  Since an HTTP/1.1 connection carries one request at a time and hyper opens one only when no idle
  connection is free, this bounds the client's connections as well as its requests in flight.
  The pool keeps at most `max_connections` idle connections.
* A wait for a slot counts in the call's duration and ends at `RetryPolicy(total_timeout=...)`
  (with the last attempt's error, or a retryable `TransportError` that sent nothing). A wait of
  100 ms or longer emits `request.queued`, with `wait_ms`.
* 128 is the default. It is enough for tens of thousands of requests a second at DynamoDB's
  latencies, and it is far below common file descriptor limits. `None` removes the limit.
* `Client(connection_idle_timeout=30.0)`: dynamoxy builds the SDK's default HTTPS client itself
  (hyper 1.x, rustls with aws-lc, proxies from the environment) with that idle timeout. A
  connection idle for longer is closed. The pool also checks it at checkout, so a Lambda
  environment thawed after a long freeze opens a new connection instead of reusing one the
  network may have dropped. TCP keepalive is left out: the SDK's builder does not offer it.

## Consequences

* A process sends at most `max_connections` requests to DynamoDB at once per client. A burst
  waits in the client instead of opening a connection per call. Measured against MiniStack,
  500 concurrent calls opened 128 sockets with the default limit, and 16 with
  `max_connections=16`.
* Applications that relied on unbounded concurrency per client see `request.queued` and raise
  the limit.
* The memory backend is bounded the same way, so tests can cover the limit with `inject_fault`
  latency.
