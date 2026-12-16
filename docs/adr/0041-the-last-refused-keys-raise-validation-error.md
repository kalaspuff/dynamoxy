# 0041: The last refused keys and DynamoDB-refused reads raise `ValidationError`

Status: Accepted (amends [0028](0028-models-without-an-entity-read-the-items-no-other-model-claims.md), [0030](0030-refused-key-values-raise-validation-error.md) and [0034](0034-query-mistakes-raise-dynamodbs-error-before-the-request.md))

## Context

ADR 0030 gave key values a model refuses `ValidationError`, so that keys from requests become a
4xx, and ADR 0034 gave query mistakes DynamoDB refuses the class DynamoDB's answer raises. Changes
made at the same time left siblings of those cases with `ValueError`, so one function raised both
classes for the same kind of input:

* `ModelSchema.check_claims` refused a partition key in the guard items' key space with
  `ValidationError` (ADR 0032) and a key another model's sort key prefix claims (ADR 0028) with
  `ValueError`;
* a key template given a `None` value raised `ValidationError`, one given a value its codec
  stores as no attribute (`""`, an empty set) `ValueError`;
* `consistent=True` on a global secondary index, a query filter on an attribute an index does not
  hold, and a projection of a global index naming one raised `ValueError`, while DynamoDB refuses
  the same requests with `ValidationException` (docs/parity, ADR 0021);
* a key holding a number DynamoDB cannot store raised `ValueError` where dynamoxy compares keys
  before the request (one operation per item in a transaction, a batch writer, a cursor given as
  a dict), and `ValidationError` everywhere else.

## Decision

All of these raise `ValidationError` (with a `FieldError` where a field is known). `ValueError`
stays for mistakes in the call that DynamoDB has no answer to: missing or unexpected key
arguments, an unknown index, a scan filter on an attribute an index does not hold (DynamoDB
accepts it, and it never matches), and a model read of a partial global index without
`.hydrate()` or `.project(...)` (dynamoxy's own rule, so that no instance shows defaults for
values it did not read).

## Consequences

Code that caught `ValueError` for these cases catches `ValidationError`. Applications that turn
`ValidationError` into a 400 now do so for keys another model claims too.
