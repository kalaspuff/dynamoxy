# 0029: A default client for model calls: `dynamoxy.use(client)` and `dynamoxy.set_default_client(client)`

Status: Accepted (amends [0011](0011-instances-remember-their-repository.md),
[0017](0017-models-create-items-with-an-explicit-client.md),
[0018](0018-models-read-items-with-an-explicit-client.md) and
[0023](0023-models-scan-and-instances-create-themselves.md)), amended by [0043](0043-review-follow-ups-retryable-clock-skew-segment-cursors-no-client.md) (`RuntimeError` for every call without a client)

## Context

[ADR 0017](0017-models-create-items-with-an-explicit-client.md) made the client the first,
positional-only argument of `Model.create`, and [0018](0018-models-read-items-with-an-explicit-client.md)
and [0023](0023-models-scan-and-instances-create-themselves.md) did the same for `get`, `query`,
`scan` and `instance.create`. 0017 considered a client taken from a context variable and rejected
it "not now": a write would go to whichever client the context holds, and the lifespan of an ASGI
application runs in a task whose context never reaches request handlers. It kept the client
positional-only so that a later version could make it optional without changing any call.

Most applications have one client per process and pass it to every model call. Code ported from
ORMs with one global connection has hundreds of model calls and no client at hand. The maintainer
decided (2026-12-05) to offer both a scoped default and a process-wide one, while a client passed
explicitly still wins. bsonic gets the same feature, with the same names and rules, so that the
two libraries keep one model API.

## Decision

* `dynamoxy.use(client)` returns a context manager (`with dynamoxy.use(client) as client:`) that
  sets a `contextvars.ContextVar` and resets it with its token on exit. Scopes nest (the innermost
  wins), concurrent tasks do not see each other's, and tasks created inside a scope keep it, as
  asyncio copies the context into a new task. A thread sees it only when it runs in a copy of the
  context: `asyncio.to_thread` copies it, and so does `threading.Thread` where
  `sys.flags.thread_inherit_context` is set (the default of free-threaded builds of Python 3.14
  and later; other builds start threads in an empty context). It is a plain `with`, which works in `async` code, and
  not a decorator: `contextlib`'s decorator form would wrap a coroutine function's call, not its
  run. A scope object is entered once at a time; each `use()` call makes a new one.
* `dynamoxy.set_default_client(client)` sets the process-wide default, and
  `set_default_client(None)` clears it. It is one module-level reference, which an assignment
  replaces atomically, also on free-threaded Python. **This is the one piece of global mutable
  state dynamoxy keeps on purpose**: the library's rules otherwise avoid global mutable state, and
  this one exists because a web framework's lifespan cannot reach request handlers through a
  context variable. Nothing sets it implicitly (neither `Client()` nor `async with client`).
* Every model call that takes a client resolves it in this order: the client passed explicitly;
  else the innermost `use()` scope of the current context; else the process-wide default; else
  `TypeError` before any I/O, with a message that names both ways, for example
  ``User.get() needs a client: pass one (`await User.get(client, <key values>)`), or set one with
  `with dynamoxy.use(client):` or `dynamoxy.set_default_client(client)` ``.
* The calls are `Model.create`, `Model.get`, `Model.query`, `Model.scan` and `instance.create()`,
  on `Model` and `PydanticModel`. The client stays first and positional-only, and becomes
  optional. A call decides whether its first positional argument is the client with
  `isinstance(arg, dynamoxy.Client)`: a key value is never a client, so `User.get("u1")` and
  `User.get(client, "u1")` cannot be confused. `query`, `scan`, `create` and `instance.create`
  take no other positional argument, so anything else there (`None` included) is refused with a
  `TypeError`, as before.
* The methods of an instance no repository read or wrote (constructed, `from_item()`, `copy()`,
  unpickled) use the current client where they raised `RuntimeError` before
  ([ADR 0011](0011-instances-remember-their-repository.md)): `save()`,
  `update()`, `add()`, `increment()`, `decrement()`, `delete()` and `refresh()` behave exactly
  as `client.model(Model).<method>(instance)` does, which binds the instance. None of these is
  surprising there: each does what the repository does with an instance it never read (`save`
  creates or replaces, `delete` deletes by key, `refresh` reads by key). Without a current
  client they still raise `RuntimeError`, whose message now names `dynamoxy.use` and
  `set_default_client` too.
* An instance read or written through the default client is bound to it like any other: its later
  writes go to that client, also outside the scope and after the default changes.
* `dynamoxy.current_client()` returns the client a call without one would use, and raises
  `RuntimeError` when there is none. It is for what is not a model call: transactions, batch
  writers, collections and the dict-level table API keep taking their client from the code.
* Unchanged: `client.model(Model)`, repository subclasses (`UserRepository(client)`, explicit by
  design), and the client's own APIs.
* Type checkers see overloads with and without the client, with the same result types:
  `User.get("u1")` and `User.get(client, "u1")` are both `User | None`, `User.query(...)` and
  `User.query(client, ...)` both `Query[User]`. `create` keeps `cls: Callable[P, M]` in both
  forms, so the field values are checked with or without a client
  ([ADR 0023](0023-models-scan-and-instances-create-themselves.md)'s cost now covers
  `Model.create()` too: without field values it type-checks as `instance.create()`, and fails at
  run time, before any I/O, when the model has required fields).

## Alternatives considered

* **Only a scope** (`use()`), as 0017 sketched: web applications create their client in the
  lifespan, whose context does not reach request handlers (verified with Starlette under
  Uvicorn), so they would need a middleware for every request. The process-wide default is the
  plain way for them, and the scope stays for tests and code that runs against several clients.
* **Only a process-wide default**: tests that run concurrently in one event loop, or code that
  serves several accounts or regions, need defaults that do not leak between tasks.
* **A client bound to the model class** (`User.bind(client)`): rejected by
  [ADR 0007](0007-repositories-over-active-record.md) for keeping one client per model; a default
  only fills in a missing argument and never overrides one.
* **`use()` as an `async with` or a decorator**: setting a context variable is synchronous, and a
  decorator on a coroutine function would set the variable while it creates the coroutine, not
  while it runs.

## Consequences

* `with dynamoxy.use(client): await User.get("u1")`, or `dynamoxy.set_default_client(client)` in
  a lifespan, removes the client from model calls; code that passes it is unchanged, and the
  explicit form stays first in reference docs.
* A write without a client goes to the client the context or the process holds. Applications with
  several accounts or regions keep passing clients, and the error for a missing client names both
  ways to set one.
* An explicit-client call costs one `isinstance` check, as before: the classmethods checked the
  client's type already. Measured on the in-memory backend, interleaved with `main`:
  `User.get(client, "u1")` 9.8-9.9 µs (9.9-10.0 µs before), `User.query(client, ...)` 2.60-2.65
  µs (2.59-2.67 µs before). Without a client, through a scope or the process-wide default, the
  same calls cost 0.1-0.3 µs more (a context variable lookup).
* A default client closed by the application makes calls without a client raise `ShutdownError`;
  clear the default where the client is closed. After `fork()`, a default set before it is a
  client created before the fork, which refuses to work in the child.
