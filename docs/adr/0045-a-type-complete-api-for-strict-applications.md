# 0045: A type-complete API for strict applications

Status: Accepted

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
  the bound, which would let every comparison with a string through again.
* `field()`, `partition_key()`, `sort_key()` and `ttl()` with `default=` or `default_factory=`
  return `Attr[T]`, so the default must fit the annotation; without them, and with `template=`, they
  return `Any` as before (`dataclass_transform` needs the specifier's result to be assignable to
  the annotation).
* Decorators return what they decorate (`client.hook()`, `client.on()`), model classes are
  `type[Any]`, and keyword options that are passed on are a `TypedDict` (`testing.ClientOptions`).
* Where a checker misses a mistake the others refuse, the suite marks the line with
  `# ty accepts: <description>`: what the checker misses, in a few words, with a link to the
  checker's issue only where one already exists. The project files nothing on other repositories
  without the maintainer's say, so a gap without an upstream issue is recorded by its description
  (or in a dynamoxy issue).

## Consequences

* Breaking for annotations only: code that passed a `bool` as a condition, compared an enum field
  with a string, or declared a default of another type than its field now fails type checking.
  Runtime behaviour does not change.
* A new public attribute without a declared type, or a public signature that lets `Any` reach an
  application, fails CI.
