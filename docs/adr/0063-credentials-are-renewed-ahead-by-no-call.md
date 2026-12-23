# 0063: Credentials are renewed well ahead, and no call waits for it

Status: Accepted

## Context

The AWS SDK's identity cache loads new credentials in the calls themselves, 5 to 10 seconds before the old
ones expire. Measured on 0.9.1 with a source that hangs or answers 500, every call from then on stalled for
6 seconds and failed, although the credentials in hand were still valid; a source that took 3 seconds held up
every call for that long. The error was a dump of Rust structures, `.retryable` was `False`, and credentials
that DynamoDB refused stayed in the cache until they expired. Tokens of roles last from 15 minutes to 12
hours, so an outage of a few seconds at the wrong moment took an application down.

Two more behaviours of aws-config 1.13 came to light with fake sources. The chain reads the profile files once, so
keys that a tool renews in them were never seen. And with a profile that does not exist, only the chain's
first load goes on to the next source: every later one fails, so a role's credentials were never renewed.

## Decision

dynamoxy has a cache of its own (`backend/aws/credentials.rs`) in the place that the SDK provides for one,
for credentials of the chain. Static `Credentials` stay with the SDK's.

* **Ahead.** Credentials are loaded again 15 minutes before they expire, or halfway through what is left
  when they last less than 30 minutes. Up to a fifth of that lead is left out at random, so that processes
  that started together do not ask together.
* **By no call, and by no timer.** The first call that finds the time has come starts one load in a task of its
  own, and goes on with the credentials in hand. An idle client asks nobody, and there is nothing to stop in
  `close()`, a fork or the interpreter's exit. The cost: after an idle time past the expiry, the next call waits
  for a load, as the first call of a client does.
* **Failures are not the calls'** while the credentials are valid. A call starts the next load after a rest of 1
  second that doubles up to 60, and is never more than a quarter of the time left. Without valid
  credentials, calls wait for the load and fail with it; the rest is then 0.1 to 2 seconds.
* **One load for all.** It belongs to no call, so one that is cancelled or times out leaves it to the others. It
  ends after 30 seconds. One older than that was frozen with its process (AWS Lambda), and is given up.
* **A failure says whether it passes.** A source that timed out, refused the connection, or answered 5xx or a
  throttle is transient: `CredentialsError` is `.retryable`, and the call tries again within its attempts
  and deadline. No source, an unusable profile, an ended SSO session and a refusal by STS are not. What cannot be told (a
  `credential_process` that failed, a token file that cannot be read) is transient once the client has loaded
  credentials before. Nothing was sent in either case, so no write is left pending.
* **Messages are dynamoxy's own.** They name the service, its host and the status, never what a source
  printed or answered: that may hold keys, tokens and URLs with secrets. Messages of STS and SSO are quoted for a
  few codes that are known to name only users, roles and times.
* **Refused credentials are loaded again once.** `ExpiredTokenException` and `UnrecognizedClientException` applied
  nothing, so the call loads the credentials again and is sent once more, at once. When DynamoDB refuses what came
  too, the next load for a refusal rests 10 seconds, doubling up to 60, until 2 minutes passed without one. That
  holds whatever keys come back: STS hands out new ones each time, and DynamoDB refuses them all in a region
  that the account has not enabled, which must not turn every call into a request to STS.
* **Neither costs retry budget** ([ADR 0033](0033-a-retry-budget-and-longer-backoff-for-throttling.md)). An attempt without
  credentials sent nothing to DynamoDB, and the load it waited for has a rest of its own. The retry after a
  refusal is needed by every call in flight at once, and each has only one. Attempts and deadlines still end them.
* **Credentials of EC2 instance metadata outlast their expiry** while the service does not answer, and expired ones that a
  source hands out are used, and asked for again after 10 seconds: DynamoDB decides. The AWS SDKs call this
  static stability.
* **A chain for each load**, which reads the files anew. Its requests to link-local addresses, the
  IPv6 addresses of the metadata services and this host pass by `HTTP_PROXY` and `HTTPS_PROXY`.

## Alternatives

* The SDK's cache with a longer `buffer_time`: it starts earlier, but still in the calls, which wait and fail with it.
* A background timer: renews for an idle client too, and has to be stopped in every way a process can end.
  Most of what it would save is one wait after a long idle time.
* Retrying a refusal with static credentials: nothing would be different.

## Consequences

* A source can be down for most of the last 15 minutes of its credentials (half of a short lifetime) without
  any call noticing. Nothing reports a failed load before the credentials expire.
* A timeout while waiting for credentials is a `CredentialsError` that names the source, where it was a
  `TransportError`.
* Credentials without an expiry (keys in the environment or a file) are loaded once, and again only
  when DynamoDB refuses them; the SDK loaded them every 15 minutes.
* A `credential_process` that hangs blocks no thread, but the SDK does not kill it when its load is
  given up, and does not tell its process id: it stays until it ends by itself.
