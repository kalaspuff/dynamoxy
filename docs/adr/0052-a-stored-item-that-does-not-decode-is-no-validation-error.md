# 0052: A stored item that does not decode is no validation error

Status: Accepted (amends [0015](0015-stored-values-decode-exactly.md))

## Context

`ItemDecodeError` was a subclass of `ValidationError`, since both list what is wrong with fields. They
ask for opposite answers. A `ValidationError` is about what the caller passed: a web handler answers it
with a 400 or 422, and nobody is alerted. An `ItemDecodeError` is about what the table holds: no caller
can fix it, and somebody has to hear of it.

A handler that catches `ValidationError` caught both. An application that an agent built from the
guides answered corrupt items with a 422, and so did the `PATCH` handler in the guide itself. #410 told
readers to catch `ItemDecodeError` first, which only helps those who read it.

## Decision

* `ItemDecodeError` derives from `DynamoxyError`. `.errors`, `.model`, `.key`, `.message` and
  `.retryable` (`False`) stay, and the message still names fields and types, not values.
  `StreamRecordError` stays an `ItemDecodeError`: a record is data that another system wrote.
* No common base class of the two, and no deprecation: a class cannot warn when an `except` clause
  matches it, and dynamoxy has no users to migrate yet.
* **The error says whose data is wrong, not which code noticed.**
  * A codec of the application's that refuses a stored value with a `ValidationError` makes the item
    undecodable: reads report it as an `ItemDecodeError`, as they do its `ValueError`.
  * Updates decode what the caller sets to plan the write (a unique value, a rendered attribute, the
    default of `set_if_not_exists()`). A nested object changed in place that its model refuses raised an
    `ItemDecodeError` there, naming a "stored" value that nobody had stored. It is a
    `ValidationError` naming the field, before any request that writes. When the item as stored does not
    decode either, that is reported.
* An update that renders a template from the item as read raises `ItemDecodeError`, with `.key` and
  `.errors`, when a stored value does not decode, whatever its codec raised. When only the update's
  own actions make a value unreadable, it is a `ValidationError` naming each field.
* A write that was applied and whose answer does not decode raises `ItemDecodeError`, saying that it was
  applied ([0015](0015-stored-values-decode-exactly.md)). As a `ValidationError` it told a handler that
  nothing was written.
* What dynamoxy does itself with either error stays: `rewrite()` counts an `ItemDecodeError` of a
  transform as a failure of that item, and `patch()` of a loaded instance reads the item again before it
  raises one.

## Consequences

* `except ValidationError` no longer catches a stored item that does not decode, so the order of a
  handler's `except` clauses does not matter for it. Code that wants both names both.
* `from_item()` raises `ItemDecodeError` for any mapping that does not fit, as it reads stored items. Build
  instances from request data with the model's constructor.
