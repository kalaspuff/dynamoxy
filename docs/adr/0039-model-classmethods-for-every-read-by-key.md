# 0039: Model classmethods for every read by key: `get_or_raise`, `exists` and `batch_get`

Status: Accepted (amends [0018](0018-models-read-items-with-an-explicit-client.md))

## Context

[ADR 0018](0018-models-read-items-with-an-explicit-client.md) gave models `get` and `query`
classmethods and left the other reads (`get_or_raise`, `exists`, `scan`, `count`, `batch_get`)
on the repository; [0023](0023-models-scan-and-instances-create-themselves.md) added `scan`.
Since [0029](0029-a-default-client-for-model-calls.md) model calls need no client, so
applications write `await User.get("u1")` and, by symmetry, `await User.get_or_raise("u1")`. An
agent that built an application from the usage guide alone did exactly that (issue #284): a
native model raised `AttributeError`, a pydantic model an `AttributeError` from deep in pydantic's
metaclass, and the working form was `dynamoxy.current_client().model(User).get_or_raise("u1")`.

## Decision

* `Model` and `PydanticModel` get the classmethods
  `get_or_raise(client, /, *key, consistent=False, **key_values)`,
  `exists(client, /, *key, consistent=False, **key_values)` and
  `batch_get(client, keys, /, *, consistent=False)`, with the optional client of `get`: a first
  positional `dynamoxy.Client` is the client, else the current client is used. They call the
  repository's methods of the same names: the same arguments, results, errors and bound
  instances. `batch_get` without keys (`User.batch_get(client)`) raises `TypeError` before any I/O.
* The three names become part of the model API: fields cannot use them, and a stored attribute
  keeps such a name with `attribute_name="exists"` (`AttributeName("exists")`) under another
  Python name.
* `count` stays on the repository and on queries and scans (`User.query(...).count()`): `count`
  is a common field name (a counter), which a classmethod would take from every model, and
  `Model.query(...).count()` and `Model.scan().count()` already read the same.
* Writes of many items (`batch_put`, `batch_delete`) and maintenance (`verify_unique`,
  `repair_unique`, `create_table`) stay on the repository.

## Consequences

* Every read by key a model offers is a classmethod with the same types in pyright, mypy, pyrefly
  and ty: `User.get_or_raise(...)` is `User`, `User.exists(...)` `bool`, `User.batch_get(...)`
  `list[User]`.
* Fields named `get_or_raise`, `exists` or `batch_get` raise `TypeError` at class creation (a
  breaking change, acceptable in 0.x).
