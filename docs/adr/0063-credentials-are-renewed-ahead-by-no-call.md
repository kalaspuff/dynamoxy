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
  that the account has not enabled, which must not turn every call into a request to STS. A call that was refused
  waits for the load and fails with it: sent again with the same credentials, it would tell the application that access is
  denied, when their source is down. Calls that were not refused wait for 2 seconds at most, and not at all once the load has
  failed: then they go on with the credentials in hand, since DynamoDB decides for each request, and one
  odd refusal must not stop a client that works.
* **Expired credentials do not take the place of valid ones.** A source that hands out ones that have expired already (a cache of
  its own, not renewed yet) counts as failed while those in hand are valid. Both are judged by the same clock, so a
  host whose clock is ahead still takes what comes.
* **An outage of the SSO token service is no ended session.** aws-config goes on with the expired token when the token
  service does not renew it, and SSO's portal then refuses that. The refusal is taken for the outage that caused it.
* **Neither costs retry budget** ([ADR 0033](0033-a-retry-budget-and-longer-backoff-for-throttling.md)). An attempt without
  credentials sent nothing to DynamoDB, and the load it waited for has a rest of its own. The retry after a
  refusal is needed by every call in flight at once, and each has only one. Attempts and deadlines still end them.
* **Credentials of EC2 instance metadata outlast their expiry** while the service does not answer, and expired ones that a
  source hands out are used, and asked for again after 10 seconds: DynamoDB decides. The AWS SDKs call this
  static stability.
* **A renewal changes the credentials of a client, never its identity.** What says who the client is comes from
  when it connected; what a tool or a service renews is read at each load:

  | A load goes by | A renewal takes |
  | --- | --- |
  | Every `AWS_*` variable and the home directory: `AWS_PROFILE`, `AWS_CONFIG_FILE`, `AWS_SHARED_CREDENTIALS_FILE`, `AWS_ROLE_ARN`, the paths of token files, the container's URI and token, keys, the endpoints of STS and SSO | as it was when the client connected |
  | The settings of the profile, and of its `source_profile`, that say whose credentials it gives: role, external ID, source, SSO session, account and role, `credential_process` | must be what they were at the first load |
  | The keys in the profile files, the token files, the SSO token cache | anew |
  | What the container endpoint, the metadata service, STS, SSO or the command answers | anew |
  | The link of the chain (environment, profile, web identity, container, instance) and the account, when both credentials state one | must be those of the first credentials |

  A load that finds something else fails as if the source were away: it is transient, calls go on with the credentials in
  hand, and the error after their expiry says what changed. A new client is who the environment and the files
  say then. A `credential_process` inherits the environment, so when that has changed the shell sets the variables
  back before it runs the command, and nothing else about the command changes. The load is refused instead when
  a variable cannot be given back: one that may hold a secret (keys, tokens, the container's URI) would show in
  the list of processes, and a value that a shell or the profile's file could read as more than text (a line
  break) could run something. On Windows every such load is refused: `cmd.exe` expands the variables of a line
  before it runs any of it, and cannot quote every value.
* **A failed renewal is an event** while calls go on: `credentials.renewal_failed`, for the first failed load and
  then at most once a minute, whatever the calls and refusals that ask for loads; `credentials.recovered` after the load that ends it.
  Without usable credentials calls fail and say why, so there is no event then. The cache has the client's event bus:
  loads belong to no call, so no call could hand their failures up. Its Python side delivers events after each call, as all of
  the core's; a kind that no log or hook wants is not built. The event leaves out what the
  error of a call may quote (messages of STS and SSO, problems of a profile file), since logs and alerts reach more people.
* **A chain for each load**, which reads the files anew, once, so that what is checked is what the SDK uses. Its requests to link-local addresses, the
  IPv6 addresses of the metadata services and this host pass by `HTTP_PROXY` and `HTTPS_PROXY`.

## Alternatives

* The SDK's cache with a longer `buffer_time`: it starts earlier, but still in the calls, which wait and fail with it.
* A background timer: renews for an idle client too, and has to be stopped in every way a process can end.
  Most of what it would save is one wait after a long idle time.
* Retrying a refusal with static credentials: nothing would be different.
* Keeping only the name of the profile and the link of the chain: another `AWS_CONFIG_FILE`, `AWS_ROLE_ARN` or container
  URI, or another role in the same profile, would still make a client somebody else.
* Asking STS who the credentials are (`GetCallerIdentity`): one more request that can fail, and that a network
  without a route to STS cannot make.

## Consequences

* One process can have clients of several identities, also when it changes `os.environ` between them. A client no longer
  notices new keys in the environment: 0.9.1 read them every 15 minutes, as the SDK does.
* Keys that a tool writes into the same profile are taken for the same identity, whoever they belong to, unless both
  versions name an `aws_account_id`: nothing else in the file tells.
* `aws-config` is built with its feature `test-util`, the only way to give its loader an environment.
* A source can be down for most of the last 15 minutes of its credentials (half of a short lifetime) without
  any call noticing.
* A timeout while waiting for credentials is a `CredentialsError` that names the source, where it was a
  `TransportError`.
* Credentials without an expiry (keys in the environment or a file) are loaded once, and again only
  when DynamoDB refuses them; the SDK loaded them every 15 minutes.
* A `credential_process` that hangs blocks no thread, but the SDK does not kill it when its load is
  given up, and does not tell its process id: it stays until it ends by itself.
