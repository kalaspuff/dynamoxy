# 0047: Reads by key take typed key values

Status: Accepted (amends [0045](0045-a-type-complete-api-for-strict-applications.md))

## Context

Every read by key took `*key: Any, **key_values: Any`, so `User.get(client, usr_id="u1")`,
`Event.get(client, "s", "7")` for an `int` sort key and `User.get(client, "u1", bogus=True)`
type-checked and failed at runtime (#335). A signature of its own per model is out of reach:
`dataclass_transform` gives checkers only the constructor, all four refuse `**kwargs: Unpack[K]`
over a type variable, and only mypy has plugins.

Six call shapes were measured on one prototype with pyright 1.1.414, mypy 2.4.1, pyrefly 1.5.3 and
ty 1.4.0. "All" means that all four refuse the mistake, "none" that none does:

| Mistake | `**key_values: Any` | `Event.stream == "s"` | `Event.stream.eq("s")` | `eq()`, key fields annotated `Key[str]` | A key class, `EventKey(stream="s", seq=1)` | Key objects, `Event.by_id("s", 1)` | `Model[str, int]` |
| --- | --- | --- | --- | --- | --- | --- | --- |
| Misspelled field | none | all | all | all | all | all | no names |
| Wrong value type | none | all | all | all | all | all but ty | all |
| Another model's field | none | all | all | all | all | all | no names |
| A field that is no key | none | none | none | all | all | no names | no names |
| Missing sort key | none | none | none | none | all | all but ty | all |
| Index read with the table's key | none | none | none | none | all | all | not covered |
| Declared a second time | no | no | no | per key field | per table key and index | per table key | type arguments |

## Decision

* A key is given as values of its fields, made by `eq()` on the model's attribute:
  `User.get(client, User.user_id.eq("u1"))`,
  `Order.get(client, Order.customer_id.eq("c1"), Order.order_id.eq("o1"))`. `eq()` returns a
  `dynamoxy.KeyValue[Owner]`, contravariant in its model as conditions are (ADR 0045). The values
  come in any order, and name the key fields or the fields their templates use, as keyword
  arguments did.
* `get()`, `get_or_raise()`, `exists()`, `key()`, `query()`, `count()`, `batch_get()` (tuples for
  keys of several fields), `dynamoxy.Get` and a collection's `query()` take them. `get()`,
  `get_or_raise()`, `exists()` and `batch_get()` still take a stored key (a mapping), and `query()`
  one as `key=`. Overloads keep a stored key and key values apart: a call takes one or the other.
* Writes and checks by key take key values too, and their other targets stay typed as before. Key
  values name their model, so a transaction's `update()` and `delete()` and the batch writer's
  `delete()` need no `model=` with them; values of two models, and an update action of another model
  than the key's, raise `ValueError`.
* `eq()`, not `==`. `==` makes a condition, whose value is encoded already, while a read by key
  validates the raw value (validators that normalize it included). With `==`, a value of the wrong
  type makes a `bool`, so the checker's message is about `bool` and not about the value, and
  `User.user_id == None` passes. A condition given as a key raises `TypeError` saying to write `eq()`.
* What the types cannot refuse stays a `ValueError` before any request: a missing sort key, a field
  that is no key, an index read with the table's key. These mistakes are in how a call is written,
  not in its data, so every run of the call raises. A declared key class would refuse them too, at
  the cost of a second declaration per table key and per index that must be kept in step; it can
  be added later as one more argument the same methods take.
* Plain values and keyword arguments leave the typed signatures (`**key_values: Never` where a
  method has no overloads), so checkers refuse them. At runtime they work as before with a
  `DeprecationWarning` until dynamoxy 0.10: it costs one branch, since key values are resolved to the same
  arguments by field name.
* `dynamoxy.attr()` returns a `Path[T, object]`: any model takes it, as with `Any`, and mypy infers the
  model of `Get(Wallet, attr(Wallet.wallet_id).eq("w1"))` from its first argument instead of `Any`.

## Consequences

* Runtime validation is unchanged: the same `ValidationError` and `ValueError`, whose messages name
  the new form (`the key needs User.user_id.eq(...)`).
* Building and resolving a key takes about 0.2 µs more than plain values did for one field, and less
  than keyword arguments did for two; a `get()` on the in-memory backend takes as long as one given a
  stored key.
* Two gaps remain for "another model's field", found at runtime with a `ValueError`: pydantic models'
  fields, whose type (`attr(Wallet.wallet_id)`) holds no model, and a collection's `query()`, which
  takes any model's fields.
* `tx.update(User.user_id.eq("u1"), Order.order_id.set("o1"))` is refused by pyright only. The key value
  and the action are both contravariant in their model, and mypy, pyrefly and ty solve the shared type
  variable to `Never`, also when it has a bound or the method has overloads. The action raises
  `ValueError` at runtime; another model's `condition=` on a `delete()` is not detected.
* An override of `Repository.update()` that names the types of its target must accept key values too.
