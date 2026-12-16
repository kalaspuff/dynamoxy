# 0030: Key values a field refuses raise `ValidationError`

Status: Accepted, amended by [0034](0034-query-mistakes-raise-dynamodbs-error-before-the-request.md), [0037](0037-key-template-values-hold-no-separator.md) and [0041](0041-the-last-refused-keys-raise-validation-error.md)

## Context

Key values that callers give (`User.get(client, "u1")`, `User.key(...)`, `query(email=...)`,
`dynamoxy.Get(...)`, keys of writes) are checked like stored values: the field's codec,
constraints and validators run, so that a normalizing validator finds what a write stored. A
value the field refused raised a plain `ValueError`, while the same rule raised
`ValidationError` (which is not a `ValueError`) from the constructor, an assignment or an update
action. Keys outside a model's `SortKeyPrefix` raised `ValueError` too.

Coding agents that built applications from the usage guide alone (December 2026) tripped over
this in three of four applications: an API that maps `ValidationError` to 422 answered a bad id or
email in a path or query parameter with a 500, and the fix they found, catching `ValueError`
too, also turns the application's own bugs into client errors. DynamoDB itself answers invalid
request input with a `ValidationException`, which dynamoxy raises as `ValidationError`.

## Decision

A key value its field refuses, a `None` key value and a key outside the model's `SortKeyPrefix`
raise `ValidationError`, with the field's `FieldError` (path, message, value) in `.errors`, before
any request. The message names the model and field and leaves out the value, as the constructor's
does.

Errors in how the call is made stay `ValueError` or `TypeError`: a missing or unexpected key
argument, a stored key in the wrong shape (`query(key=...)`), an index the model does not have.
They are bugs to fix in the code, not input to answer with a 4xx.

`ValidationError` stays a subclass of `DynamoxyError` only. Making it a `ValueError` too would
let one `except ValueError` cover both, but it would also make every service-side
`ValidationException` a `ValueError`, and would keep the trap for code that catches
`ValidationError`.

## Consequences

- One `except dynamoxy.ValidationError` handles invalid input wherever it arrives.
- Breaking: code that caught `ValueError` around reads by key catches `ValidationError` now.
