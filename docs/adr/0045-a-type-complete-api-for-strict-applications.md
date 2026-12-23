# 0045: A type-complete API for strict applications

Status: Accepted, amended by [0047](0047-typed-key-values.md) (typed key values, `attr()` paths)

## Context

Applications that use dynamoxy run pyright (Pylance), mypy, pyrefly or ty, many of them in strict
mode (pyright's `strict`, `mypy --strict`), where an `Any` or an unknown type that a library lets
into their code is an error. The typing suite (`tests/typecheck`) checked what the four checkers
infer, but in their default modes, and nothing checked the API as a whole:

* `pyright --verifytypes dynamoxy` scored 82.4%: attributes assigned in `__init__` without a
  declared type and overrides of declared attributes were "ambiguous" (another checker may infer
  them differently), and every signature naming `Client` was partially unknown because of them.
* Conditions were typed `Condition | bool` wherever a condition is taken (`filter()`, `where()`,
  `condition=`, `tx.check()`, `and_()`, `&`, `|`). A comparison with a value of another type than
  the field's matches none of `Path.__eq__`'s overloads, and Python falls back to the other
  operand's `__eq__`, a `bool`: `filter(User.visits == "3")` type-checked and raised only at runtime.
  `bool` is never a valid condition at runtime either (`as_condition` raises `TypeError`).
* `field(default=...)` returned `Any`, so a default of the wrong type passed; `client.hook()`
  returned `Callable[..., Any]`; a bare `type` for model classes made mypy read
  `client.model(error.model)` as `Repository[Never]`; `testing.memory_client(**options)` took any
  option.

## Decision

* The public API is type-complete: `scripts/check_typing.py` runs `pyright --verifytypes dynamoxy
  --ignoreexternal` on the package as a wheel installs it and fails below 100%, and runs the typing
  suite, the examples and the documentation's examples with pyright in strict mode (but for the
  rules about unused names) and `mypy --strict`.
* Parameters that take a condition take `Condition` (with `None` where it is optional), not
  `bool`: a comparison of the wrong type is refused where it is used. Enum fields compare with
  their members; plain values still work at runtime. No overload takes a `StrEnum` member's value:
  written for `Path[E]` with `E: StrEnum`, mypy, pyrefly and ty match it for any `Attr`, ignoring
  the bound, which would let every comparison with a string through again. (Measured again with
  mypy 2.4, pyrefly 1.5.3 and ty 1.4.0: mypy honours the bound now, pyrefly and ty still do not.)
* `field()`, `partition_key()`, `sort_key()` and `ttl()` with `default=` or `default_factory=`
  return `Attr[T]`, so the default must fit the annotation; without them, and with `template=`, they
  return `Any` as before (`dataclass_transform` needs the specifier's result to be assignable to
  the annotation).
* A `default_factory=` that takes the other fields' values has an overload of its own, with the
  values typed `dict[str, object]`. From a union `Callable[[], T] | Callable[[dict[str, Any]], T]`
  mypy, pyrefly and ty leave a lambda's parameter untyped, and with `Any` values the factory's
  result is never checked against the field: an application narrows a value with `cast()`, and a
  factory that returns another type than the field's is refused by all four checkers.
* Writes of model instances (`batch.put()`, `batch.delete()`, the transaction's `create()`,
  `put()`, `save()` and `delete()`) take `Model | PydanticModel`; a key is taken only with
  `model=`. Plain values that only fail at runtime (`batch.put(42)`, `tx.delete("u1")`) are refused.
* Kinds that a public attribute holds are `Literal`s (`UnprocessedItemsError.unprocessed`), and
  `dir(dynamoxy)` (a module `__dir__`) lists the public names and submodules, not the package's
  own imports, so that editors and REPLs complete only the API.
* `Path`, `Condition` and `UpdateAction` have a type parameter for the model they belong to
  (`Path[T, Owner]`, `Condition[Owner]`, `UpdateAction[Owner]`), contravariant (an action of a
  model is one of its subclasses too) and defaulting to `Any`, so that a bare `Condition` or
  `Path[int]` in an annotation is any model's. `Attr.__get__` binds it from the class the attribute
  is read from (`User.visits` is an `Attr[int, User]`), and a model's writes (`update()`, `save()`,
  `delete()`, `increment()`, `add()`, the repository's, the transaction's), `filter()`, `where()`
  and `tx.check()` take only their model's: `await user.update(Order.total.set(1))` and
  `User.scan().filter(Order.total > 1)` are refused by all four checkers. Untyped paths
  (`F("x")`) and pydantic models' (`attr(Wallet.balance)`, typed from the value's type, which
  holds no model) keep the default and are taken anywhere. Conditions of two unrelated models
  combine (`&`, `|`, `and_()`, `or_()`) to a `Condition[Never]`, of no model, which only reads of
  several models take: a collection's `query()` and `scan()` return `CollectionQuery` and
  `CollectionScan`, whose `filter()` and `where()` take any model's conditions. A transaction's `update()` of a key
  without `model=` takes the key as `Model.key()` returns it (a mapping), a tuple or a plain value,
  so that an instance of another model never falls to that overload. The default is
  `typing_extensions.TypeVar(default=Any)` for type checkers (PEP 696 is Python 3.13 syntax; the
  checkers ship typing_extensions' stubs, the runtime needs none), so these three classes use
  `Generic[...]` instead of PEP 695 parameters, and `Path.__class_getitem__` fills the owner with
  `Any` at runtime (`Attr[int]` in a model's annotations). Reads by key took any key values
  (`User.get(client, "u1", bogus=True)` type-checked) until
  [ADR 0047](0047-typed-key-values.md), which types them. Two gaps remain: mypy reads a subclass's
  field as its base's where the context asks for it (`user.increment(Admin.level)`, since
  `type[Admin]` fits `owner: type[M]` with `M = User`), and pyrefly combines conditions of two
  models with `&` or `and_()` as `Condition[Order | User]`, which a read of `User` takes; the
  suite records both.
* `== None` and `!= None` are conditions of every model field (`Condition[Owner]`), not only of
  fields that can be `None`: at runtime they ask whether the item has the attribute, which items
  another writer stored can lack (Decimal fields took `None` already).
* `testing.ClientOptions` is a closed `TypedDict` (PEP 728, `closed=True`), so all four checkers
  refuse an unknown keyword of `testing.memory_client(**options)`: ty accepts unknown keys of an
  open `TypedDict` on purpose, as PEP 728 says of `TypedDict`s not marked closed. `typing.TypedDict`
  takes `closed=` only from Python 3.15: checkers read `typing_extensions.TypedDict`, and before
  3.15 a runtime stand-in (`_utils.ClosedTypedDict`) builds the same `TypedDict` without it.
* Decorators return what they decorate (`client.hook()`, `client.on()`), model classes are
  `type[Any]`, and keyword options that are passed on are a `TypedDict` (`testing.ClientOptions`).
* Where a checker misses a mistake the others refuse, the suite marks the line with
  `# ty accepts: <description>` (or `# pyrefly accepts: <description>`): what the checker misses, in a few words, with a link to the
  checker's issue only where one already exists. The project files nothing on other repositories
  without the maintainer's say, so a gap without an upstream issue is recorded by its description
  (or in a dynamoxy issue).

## Consequences

* Breaking for annotations only: code that passed a `bool` as a condition, compared an enum field
  with a string, or declared a default of another type than its field now fails type checking.
  Runtime behaviour does not change.
* A new public attribute without a declared type, or a public signature that lets `Any` reach an
  application, fails CI.
