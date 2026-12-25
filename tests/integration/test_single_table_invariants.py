"""Stateful property tests of a single-table design (issue #176; tests/invariants.py is the harness).

One table holds shoppers (an entity, versioned, with a key template), their baskets (an entity
without a version, whose index keys are derived from its fields, one of them from a counter) and
memos (a model without an entity, ADR 0028), in the same partitions, and visits, whose items hold
the fields of their key templates in their keys only (ADR 0061). The machine creates, puts,
saves, updates, upserts and deletes them (by key and through instances), batch-writes baskets,
commits transactions across the models, and makes the next write meet a race or a fault. After
every step a raw scan of the table must hold what the reference model holds, with keys and derived
attributes rendered from the values stored, and the models' reads must see their own items only:

* queries and scans of baskets and memos return exactly the reference's baskets and memos of the
  partition (memos leave out the items that the entities claim), and counts agree;
* the index of baskets by status, ordered by their total, holds every basket under its status;
* reads by key find each model's own items, and nothing at another model's key;
* no write of a visit stores the fields read from its key.
"""

from __future__ import annotations

import dataclasses
from collections.abc import Awaitable, Mapping
from datetime import date, datetime
from typing import Any, override

from hypothesis import strategies as st
from hypothesis.stateful import Bundle, invariant, rule

import dynamoxy
from dynamoxy import Attr, GlobalIndex, Model, SortKeyPrefix, field, partition_key, sort_key
from tests.invariants import (
    FAULTS,
    GONE,
    PARTIAL,
    STALE,
    Fails,
    Held,
    InvariantMachine,
    Ok,
    Operation,
    Outcome,
    Versions,
    is_partial,
    loaded_item,
    machine_settings,
    with_value,
)

TABLE = "invariants-app"


class Shopper(Model, table=TABLE, entity="Shopper"):
    pk: Attr[str] = partition_key(template="SHOPPER#{shopper_id}")
    sk: Attr[str] = sort_key(template="PROFILE")
    shopper_id: Attr[str]
    name: Attr[str] = field(default="")
    credit: Attr[int] = field(default=0)
    created_at: Attr[datetime] = dynamoxy.created_at()
    updated_at: Attr[datetime] = dynamoxy.updated_at()
    version: Attr[str] = dynamoxy.version()


class Basket(Model, table=TABLE, entity="Basket"):
    pk: Attr[str] = partition_key(template="SHOPPER#{shopper_id}")
    sk: Attr[str] = sort_key(template="BASKET#{basket_id}")
    shopper_id: Attr[str]
    basket_id: Attr[str]
    status: Attr[str] = field(default="open")
    total: Attr[int] = field(default=0)
    gsi1pk: Attr[str] = field(template="STATUS#{status}")
    rank: Attr[str] = field(template="TOTAL#{total:04d}")

    by_status = GlobalIndex("gsi1", partition_key=gsi1pk, sort_key=rank)


class Memo(Model, table=TABLE):
    """No entity: it reads the items that neither shoppers nor baskets claim."""

    pk: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    text: Attr[str] = field(default="")


class Visit(Model, table=TABLE, entity=SortKeyPrefix("VISIT#")):
    """Read from the keys of a layout that stores neither the fields nor an entity type."""

    pk: Attr[str] = partition_key(template="SHOPPER#{shopper_id}")
    sk: Attr[str] = sort_key(template="VISIT#{day}#{n:03d}")
    shopper_id: Attr[str] = field(from_key=True)
    day: Attr[date] = field(from_key=True)
    n: Attr[int] = field(from_key=True)
    pages: Attr[int] = field(default=0)
    summary: Attr[str] = field(template="{shopper_id}#{n}#{pages}")


SHOPPERS = ("s1", "s2")
VISITS = ((date(2026, 5, 1), 7), (date(2026, 5, 2), 12))
BASKETS = ("b1", "b2")
MEMO_PARTITIONS = ("SHOPPER#s1", "SHOPPER#s2", "MEMOS")
MEMO_SORTS = ("m1", "m2")
NAMES = ("", "ann")
STATUSES = ("open", "paid")
TEXTS = ("", "hi")


@dataclasses.dataclass(frozen=True)
class Stored:
    """An item as the reference model knows it."""

    kind: str  # Shopper, Basket, Memo, Visit
    fields: tuple[tuple[str, Any], ...]

    def get(self, name: str) -> Any:
        return dict(self.fields)[name]

    def replace(self, **changes: Any) -> Stored:
        return Stored(self.kind, tuple({**dict(self.fields), **changes}.items()))


type Key = tuple[str, str]

FIELDS = {"Shopper": ("name", "credit"), "Basket": ("status", "total"), "Memo": ("text",), "Visit": ("pages",)}
DEFAULTS = {"name": "", "credit": 0, "status": "open", "total": 0, "text": "", "pages": 0}


def key_of(kind: str, ids: tuple[Any, ...]) -> Key:
    match kind:
        case "Shopper":
            return (f"SHOPPER#{ids[0]}", "PROFILE")
        case "Basket":
            return (f"SHOPPER#{ids[0]}", f"BASKET#{ids[1]}")
        case "Visit":
            return (f"SHOPPER#{ids[0]}", f"VISIT#{ids[1].isoformat()}#{ids[2]:03d}")
    return (ids[0], ids[1])


def stored(kind: str, **values: Any) -> Stored:
    return Stored(kind, tuple((name, values[name]) for name in FIELDS[kind]))


def value_of_item(item: dict[str, Any]) -> Stored:
    kind = item.get("_type", "Visit" if item["sk"].startswith("VISIT#") else "Memo")
    return Stored(kind, tuple((name, item.get(name, DEFAULTS[name])) for name in FIELDS[kind]))


@dataclasses.dataclass(frozen=True)
class Action:
    """An update action of one model, and what it does to the stored values."""

    name: str  # the field
    value: Any
    increment: bool = False

    @property
    def attribute(self) -> str:
        return self.name

    @property
    def changes_part(self) -> bool:
        """Whether what it stores depends on the stored value."""
        return self.increment

    def build(self, model: Any) -> dynamoxy.UpdateAction:
        path = getattr(model, self.name)
        return path.increment(self.value) if self.increment else path.set(self.value)

    def apply(self, values: Stored) -> Stored:
        new = values.get(self.name) + self.value if self.increment else self.value
        return values.replace(**{self.name: new})

    def __repr__(self) -> str:
        return f"{self.name}{'+=' if self.increment else '='}{self.value!r}"


ACTIONS = {
    "Shopper": st.lists(
        st.one_of(
            st.builds(Action, st.just("name"), st.sampled_from(NAMES)),
            st.builds(Action, st.just("credit"), st.integers(1, 3), st.just(True)),
        ),
        min_size=1,
        max_size=2,
        unique_by=lambda action: action.name,
    ),
    "Basket": st.lists(
        st.one_of(
            st.builds(Action, st.just("status"), st.sampled_from(STATUSES)),
            st.builds(Action, st.just("total"), st.integers(1, 3), st.just(True)),
            st.builds(Action, st.just("total"), st.integers(0, 5)),
        ),
        min_size=1,
        max_size=2,
        unique_by=lambda action: action.name,
    ),
    "Memo": st.lists(st.builds(Action, st.just("text"), st.sampled_from(TEXTS)), min_size=1, max_size=1),
    "Visit": st.lists(
        st.one_of(
            st.builds(Action, st.just("pages"), st.integers(1, 3), st.just(True)),
            st.builds(Action, st.just("pages"), st.integers(0, 5)),
        ),
        min_size=1,
        max_size=1,
    ),
}
MODELS: dict[str, Any] = {"Shopper": Shopper, "Basket": Basket, "Memo": Memo, "Visit": Visit}


@dataclasses.dataclass
class Step:
    """One write of one item (see tests/invariants.py)."""

    kind: str  # create, put, save, update, delete
    model: str
    ids: tuple[Any, ...]
    held: Held | None = None
    values: Stored | None = None  # what create/put/save write
    version: str | None = None
    chosen: tuple[Action, ...] = ()
    upsert: bool = False
    partial: bool = False
    loaded: Stored | None = None  # the item the instance was loaded with
    patch: bool = False  # an update from a dict (Repository.patch)

    def __repr__(self) -> str:
        target = repr(self.held) if self.held is not None else f"{self.model}{self.ids}"
        extras = [repr(list(self.chosen))] if self.chosen else []
        if self.upsert:
            extras.append("upsert=True")
        return f"{self.kind}({', '.join([target, *extras])})"

    @property
    def key(self) -> Key:
        return key_of(self.model, self.ids)

    @property
    def patches(self) -> bool:
        return self.patch

    @property
    def instance(self) -> Any:
        return self.held.instance if self.held is not None else None

    def predict(self, reference: Any, versions: Versions) -> Outcome:
        current: Stored | None = reference.get(self.key)
        if self.kind in ("create", "put", "save") and self.partial:
            return PARTIAL
        if self.upsert and self.partial:
            return Fails((ValueError,), "an upsert of a partial instance could create the item from made-up values")
        checked = self.kind in ("save", "update", "delete")
        if self.model == "Shopper" and self.held is not None and self.version is not None and checked:
            if current is None:
                return GONE
            if versions.get(self.key) != self.version:
                return STALE
        match self.kind:
            case "create":
                if current is not None:
                    return Fails((dynamoxy.ItemAlreadyExistsError,), "the item exists")
                return Ok(with_value(reference, self.key, self.values))
            case "put":
                return Ok(with_value(reference, self.key, self.values))
            case "save":
                if self.model == "Shopper" and self.version is None and current is not None:
                    return Fails(
                        (dynamoxy.VersionConflictError, dynamoxy.ItemAlreadyExistsError),
                        "a save of an instance without a version creates the item",
                    )
                return Ok(with_value(reference, self.key, self.values))
            case "update":
                if current is None:
                    if not self.upsert:
                        return Fails((dynamoxy.ItemNotFoundError,), "the item does not exist")
                    # What an upsert creates: an instance's values (but for the fields the actions
                    # change, which they change from nothing), or the defaults by key.
                    defaults = stored(self.model, name="", credit=0, status="open", total=0, text="", pages=0)
                    current = self.values or defaults
                    current = current.replace(**{action.name: defaults.get(action.name) for action in self.chosen})
                after = current
                for action in self.chosen:
                    after = action.apply(after)
                return Ok(with_value(reference, self.key, after))
            case "delete":
                return Ok(with_value(reference, self.key, None))
        raise AssertionError(self.kind)

    def tolerated(self, reference: Any) -> tuple[type[BaseException], ...]:
        """Failures allowed besides the prediction."""
        if self.upsert and self.loaded is not None and reference.get(self.key) != self.loaded:
            # An upsert of a loaded instance is not planned again when the item changed since
            # (the error says to refresh the instance): created again from the instance, it
            # could bring back values another writer removed.
            return (dynamoxy.ConditionalCheckFailedError,)
        return ()

    def stale_guards(self, reference: Any) -> bool:
        """Whether a transaction must cancel: derived attributes rendered from the item as loaded, changed since."""
        counter = {"Basket": "total", "Visit": "pages"}.get(self.model)
        if self.loaded is None or self.kind != "update" or counter is None:
            return False
        if not any(action.increment for action in self.chosen):
            return False
        current = reference.get(self.key)
        return current is None or current.get(counter) != self.loaded.get(counter)

    def intended_guards(self, reference: Any) -> set[str]:
        return set()

    def field_values(self) -> dict[str, Any]:
        """The key as field values (what an upsert creates the item from)."""
        names = {
            "Shopper": ("shopper_id",),
            "Basket": ("shopper_id", "basket_id"),
            "Memo": ("pk", "sk"),
            "Visit": ("shopper_id", "day", "n"),
        }[self.model]
        return dict(zip(names, self.ids, strict=True))

    def key_values(self) -> list[dynamoxy.KeyValue]:
        return [getattr(MODELS[self.model], name).eq(value) for name, value in self.field_values().items()]

    def target(self) -> Any:
        if self.instance is not None:
            return self.instance
        if self.upsert:
            return self.field_values()
        return MODELS[self.model].key(*self.key_values())

    def run(self, machine: SingleTableMachine) -> Awaitable[Any]:
        model = MODELS[self.model]
        repository = machine.client.model(model)
        instance = self.instance
        match self.kind:
            case "create":
                return repository.create(instance)
            case "put":
                return repository.put(instance)
            case "save":
                return repository.save(instance)
            case "update" if self.patch:
                values = {action.name: action.value for action in self.chosen}
                return repository.patch(self.target(), values, upsert=self.upsert, fields=dynamoxy.ALL_FIELDS)
            case "update":
                return repository.update(
                    self.target(), *(action.build(model) for action in self.chosen), upsert=self.upsert
                )
            case "delete":
                return repository.delete(self.target())
        raise AssertionError(self.kind)

    def add_to(self, transaction: dynamoxy.Transaction, machine: SingleTableMachine) -> None:
        model = MODELS[self.model]
        match self.kind:
            case "create":
                transaction.create(self.instance)
            case "put":
                transaction.put(self.instance)
            case "save":
                transaction.save(self.instance)
            case "update":
                transaction.update(
                    self.target(), *(action.build(model) for action in self.chosen), upsert=self.upsert, model=model
                )
            case "delete":
                transaction.delete(self.target(), model=model)


def new_instance(model: str, ids: tuple[Any, ...], values: Stored) -> Any:
    fields = dict(values.fields)
    match model:
        case "Shopper":
            return Shopper(shopper_id=ids[0], **fields)
        case "Basket":
            return Basket(shopper_id=ids[0], basket_id=ids[1], **fields)
        case "Visit":
            return Visit(shopper_id=ids[0], day=ids[1], n=ids[2], **fields)
    return Memo(pk=ids[0], sk=ids[1], **fields)


def values_strategy(model: str) -> st.SearchStrategy[Stored]:
    match model:
        case "Shopper":
            return st.builds(
                lambda name, credit: stored("Shopper", name=name, credit=credit),
                st.sampled_from(NAMES),
                st.integers(0, 2),
            )
        case "Basket":
            return st.builds(
                lambda status, total: stored("Basket", status=status, total=total),
                st.sampled_from(STATUSES),
                st.integers(0, 5),
            )
        case "Visit":
            return st.builds(lambda pages: stored("Visit", pages=pages), st.integers(0, 5))
    return st.builds(lambda text: stored("Memo", text=text), st.sampled_from(TEXTS))


def ids_strategy(model: str) -> st.SearchStrategy[tuple[Any, ...]]:
    match model:
        case "Shopper":
            return st.tuples(st.sampled_from(SHOPPERS))
        case "Basket":
            return st.tuples(st.sampled_from(SHOPPERS), st.sampled_from(BASKETS))
        case "Visit":
            return st.builds(
                lambda shopper, visit: (shopper, *visit), st.sampled_from(SHOPPERS), st.sampled_from(VISITS)
            )
    return st.tuples(st.sampled_from(MEMO_PARTITIONS), st.sampled_from(MEMO_SORTS))


model_names = st.sampled_from(tuple(MODELS))


@st.composite
def by_key_steps(draw: st.DrawFn) -> Step:
    model = draw(model_names)
    ids = draw(ids_strategy(model))
    kind = draw(st.sampled_from(("create", "put", "update", "upsert", "delete")))
    if kind in ("create", "put"):
        values = draw(values_strategy(model))
        return Step(kind, model, ids, held=Held(f"fresh {model}{ids}", new_instance(model, ids, values)), values=values)
    if kind in ("update", "upsert"):
        return Step("update", model, ids, chosen=tuple(draw(ACTIONS[model])), upsert=kind == "upsert")
    return Step("delete", model, ids)


class SingleTableMachine(InvariantMachine):
    """Shoppers, baskets, memos and visits in one table."""

    tables = (Shopper, Basket, Memo, Visit)
    versioned = False  # only shoppers are: their versions are checked by the reference
    held = Bundle("held")

    async def items(self) -> tuple[dict[Any, dict[str, Any]], dict[str, dict[str, Any]]]:
        items = await self.client.table(TABLE).scan(consistent=True).all()
        return {(item["pk"], item["sk"]): item for item in items}, {}

    def value_of(self, item: dict[str, Any]) -> Stored:
        return value_of_item(item)

    async def check_store(self, reference: Any) -> None:
        items, _ = await self.items()
        actual = {key: value_of_item(item) for key, item in items.items()}
        assert actual == reference, f"stored {actual}, expected {reference}"
        for (pk, sk), item in items.items():
            match item.get("_type"):
                case "Shopper":
                    assert (pk, sk) == key_of("Shopper", (item["shopper_id"],))
                    assert item.get("version"), "every shopper has a version"
                case "Basket":
                    assert (pk, sk) == key_of("Basket", (item["shopper_id"], item["basket_id"]))
                    status, total = item.get("status", "open"), item.get("total", 0)
                    assert item["gsi1pk"] == f"STATUS#{status}", f"derived gsi1pk of {item}"
                    assert item["rank"] == f"TOTAL#{total:04d}", f"derived rank of {item}"
                case None if sk.startswith("VISIT#"):
                    assert set(item) <= {"pk", "sk", "pages", "summary", "_wid"}, f"a visit {item}"
                    shopper, n = pk.removeprefix("SHOPPER#"), int(sk.split("#")[2])
                    assert item["summary"] == f"{shopper}#{n}#{item.get('pages', 0)}", f"derived summary of {item}"
                case None:
                    assert set(item) <= {"pk", "sk", "text", "_wid"}, f"a memo {item}"
                case other:
                    raise AssertionError(f"unexpected entity {other}")

    async def read_back(self, step: Any) -> Any:
        return await self.client.model(MODELS[step.model]).get(*step.key_values(), consistent=True)

    # ---- rules: instances ---------------------------------------------------------------------

    @override
    def fields_of(self, values: Stored) -> dict[str, Any]:
        return dict(values.fields)

    @override
    def read_as(self, step: Any, item: Mapping[str, Any]) -> dict[str, Any]:
        return {name: item.get(name, DEFAULTS[name]) for name in FIELDS[step.model]}

    @override
    def values_from(self, step: Any, fields: Mapping[str, Any]) -> Stored:
        return stored(step.model, **fields)

    def instance_step(self, kind: str, held: Held, **options: Any) -> Step:
        instance = held.instance
        model = type(instance).__name__
        partial = is_partial(instance)
        state = dynamoxy.schema_of(type(instance)).state(instance)
        if partial and state is not None and state.partial is not None:  # the key as read
            assert model != "Visit", "nothing projects visits"
            pk, sk = state.partial["pk"], state.partial["sk"]
            ids = (pk.removeprefix("SHOPPER#"), sk.removeprefix("BASKET#")) if model == "Basket" else (pk, sk)
        else:
            ids = {
                "Shopper": lambda: (instance.shopper_id,),
                "Basket": lambda: (instance.shopper_id, instance.basket_id),
                "Memo": lambda: (instance.pk, instance.sk),
                "Visit": lambda: (instance.shopper_id, instance.day, instance.n),
            }[model]()
        item = loaded_item(instance) if instance.is_loaded else None
        values = None if partial else stored(model, **{name: getattr(instance, name) for name in FIELDS[model]})
        return Step(
            kind,
            model,
            ids,
            held=held,
            values=values,
            version=getattr(instance, "version", None),
            partial=partial,
            loaded=value_of_item(item) if item is not None else None,
            **options,
        )

    @rule(target=held, data=st.data(), model=model_names)
    def fresh(self, data: st.DataObject, model: str) -> Held:
        ids = data.draw(ids_strategy(model))
        values = data.draw(values_strategy(model))
        return Held(self.label(f"fresh {model}{ids}"), new_instance(model, ids, values))

    @rule(target=held, data=st.data(), model=model_names)
    def load(self, data: st.DataObject, model: str) -> Held:
        ids = data.draw(ids_strategy(model))
        key = key_of(model, ids)
        target = Step("update", model, ids)
        found = self.run(self.client.model(MODELS[model]).get(*target.key_values(), consistent=True))
        current = self.reference.get(key)
        if current is None or current.kind != model:
            assert found is None, f"{model}.get{key} found {found!r}: another model's item, or none"
            return Held(self.label(f"fresh {model}{ids}"), new_instance(model, ids, data.draw(values_strategy(model))))
        assert found is not None
        assert value_of_item(found.to_item()) == current
        return Held(self.label(f"loaded {model}{ids}"), found)

    @rule(target=held, data=st.data(), with_total=st.booleans())
    def project(self, data: st.DataObject, with_total: bool) -> Held:
        """A partial basket (``project(..., as_model=True)``)."""
        ids = data.draw(ids_strategy("Basket"))
        query = self.client.model(Basket).query(Basket.shopper_id.eq(ids[0]))
        fields = [Basket.status, *([Basket.total] if with_total else [])]
        found = [
            basket
            for basket in self.run(query.project(*fields, as_model=True).all())
            if basket.sk == f"BASKET#{ids[1]}"
        ]
        if not found:
            assert self.reference.get(key_of("Basket", ids)) is None
            return Held(
                self.label(f"fresh Basket{ids}"), new_instance("Basket", ids, stored("Basket", status="open", total=0))
            )
        (basket,) = found
        assert is_partial(basket)
        return Held(self.label(f"partial Basket{ids}"), basket)

    # ---- rules: writes ------------------------------------------------------------------------

    @rule(held=held, kind=st.sampled_from(("create", "put", "save", "delete")))
    def write(self, held: Held, kind: str) -> None:
        self.attempt(Operation([self.instance_step(kind, held)]))

    @rule(held=held, data=st.data(), upsert=st.booleans())
    def update(self, held: Held, data: st.DataObject, upsert: bool) -> None:
        model = type(held.instance).__name__
        self.attempt(
            Operation([self.instance_step("update", held, chosen=tuple(data.draw(ACTIONS[model])), upsert=upsert)])
        )

    @rule(held=held, data=st.data())
    def patch(self, held: Held, data: st.DataObject) -> None:
        """A partial update from a dict (#193): derived index keys follow, and the entity type stays."""
        chosen = tuple(action for action in data.draw(ACTIONS[type(held.instance).__name__]) if not action.increment)
        self.attempt(Operation([self.instance_step("update", held, chosen=chosen, patch=True)]))

    @rule(step=by_key_steps())
    def by_key(self, step: Step) -> None:
        self.attempt(Operation([step]))

    @rule(
        steps=st.lists(by_key_steps(), min_size=2, max_size=3, unique_by=lambda step: step.key),
        held=st.none() | held,
        kind=st.sampled_from(("update", "save", "delete")),
        data=st.data(),
    )
    def transaction(self, steps: list[Step], held: Held | None, kind: str, data: st.DataObject) -> None:
        if held is not None:
            step = self.instance_step(
                kind, held, chosen=tuple(data.draw(ACTIONS[type(held.instance).__name__])) if kind == "update" else ()
            )
            steps = [*(other for other in steps if other.key != step.key), step]
        self.attempt(Operation(steps, transaction=True))

    @rule(
        baskets=st.lists(
            st.tuples(ids_strategy("Basket"), values_strategy("Basket")),
            min_size=1,
            max_size=4,
            unique_by=lambda entry: entry[0],
        ),
        deletes=st.lists(ids_strategy("Basket"), max_size=2, unique=True),
    )
    def batch(self, baskets: list[tuple[tuple[str, ...], Stored]], deletes: list[tuple[str, ...]]) -> None:
        """batch_put() of baskets, then batch_delete() of others."""
        baskets_repository = self.client.model(Basket)
        instances = [new_instance("Basket", ids, values) for ids, values in baskets]
        self.run(baskets_repository.batch_put(instances))
        after = dict(self.reference)
        for ids, values in baskets:
            after[key_of("Basket", ids)] = values
        self.run(self.check_store(after))
        self.reference = after
        for instance in instances:
            assert instance.is_loaded
        if deletes:
            self.run(
                baskets_repository.batch_delete(
                    [Basket.key(Basket.shopper_id.eq(ids[0]), Basket.basket_id.eq(ids[1])) for ids in deletes]
                )
            )
            for ids in deletes:
                after = dict(after)
                after.pop(key_of("Basket", ids), None)
            self.run(self.check_store(after))
            self.reference = after

    @rule(
        model=model_names,
        held=st.lists(held, max_size=4),
        data=st.data(),
        concurrency=st.sampled_from((1, 3)),
        most=st.sampled_from((2, 100)),
    )
    def delete_many(self, model: str, held: list[Held], data: st.DataObject, concurrency: int, most: int) -> None:
        """Deletes of one model's instances and by key, in one call (#282)."""
        by_key = [Step("delete", model, ids) for ids in data.draw(st.lists(ids_strategy(model), max_size=3))]
        mine = [self.instance_step("delete", one) for one in held if type(one.instance).__name__ == model]
        steps = {step.key: step for step in (*by_key, *mine)}
        repository = self.client.model(MODELS[model])
        self.attempt_many(repository, list(steps.values()), concurrency=concurrency, most=most)

    @rule(data=st.data(), model=model_names, segments=st.sampled_from((1, 3)), page_size=st.sampled_from((1, 100)))
    def rewrite(self, data: st.DataObject, model: str, segments: int, page_size: int) -> None:
        """A rewrite of one model's items, while another writer updates or deletes some of them.

        Baskets and memos have no version: their attributes are compared (#194). No change of the
        other writer is lost, no item it deletes comes back, and other models' items stay as they are.
        """
        ids = ids_strategy(model)
        changes = data.draw(st.dictionaries(ids, st.none() | ACTIONS[model], max_size=2))
        races = {key_of(model, key): (key, change) for key, change in changes.items()}
        chosen = {key_of(model, key) for key in data.draw(st.sets(ids))}
        field_name = {"Shopper": "credit", "Basket": "total", "Memo": "text", "Visit": "pages"}[model]
        reference: Any = dict(self.reference)

        def changed(value: Any) -> Any:
            return ("a" if value != "a" else "b") if model == "Memo" else value + 1

        async def change(item: Any) -> Any:
            nonlocal reference
            key = (item.pk, item.sk)
            if key in races:
                target, actions = races.pop(key)
                step = Step("delete" if actions is None else "update", model, target, chosen=tuple(actions or ()))
                outcome = step.predict(reference, {})
                assert isinstance(outcome, Ok)
                await step.run(self)
                reference = outcome.after
            if key not in chosen:
                return None
            setattr(item, field_name, changed(getattr(item, field_name)))
            return item

        mine = [key for key, value in reference.items() if value.kind == model]
        rewriting = self.client.model(MODELS[model]).rewrite(change, segments=segments, page_size=page_size)
        result = self.run(rewriting)
        written = [key for key in mine if key in chosen and key in reference]
        assert (result.read, result.written, result.failed) == (len(mine), len(written), 0)
        after = dict(reference)
        for key in written:
            after[key] = after[key].replace(**{field_name: changed(after[key].get(field_name))})
        self.reference = after

    # ---- rules: interleavings and faults ------------------------------------------------------

    @rule(step=by_key_steps())
    def race_next(self, step: Step) -> None:
        """Another writer writes after the read the next operation plans with."""
        self.race = step
        self.fault = None

    @rule(fault=st.sampled_from(FAULTS))
    def fault_next(self, fault: str) -> None:
        self.fault = fault
        self.race = None

    # ---- invariants ---------------------------------------------------------------------------

    @invariant()
    def consistent(self) -> None:
        self.run(self.check_store(self.reference))

    @invariant()
    def reads_see_their_own_items(self) -> None:
        self.run(self.check_reads())

    async def check_reads(self) -> None:
        reference = self.reference
        baskets, memos = self.client.model(Basket), self.client.model(Memo)
        visits = self.client.model(Visit)
        for shopper_id in SHOPPERS:
            partition = f"SHOPPER#{shopper_id}"
            expected = {key: value for key, value in reference.items() if key[0] == partition}
            found = await baskets.query(Basket.shopper_id.eq(shopper_id)).all()
            assert {(basket.pk, basket.sk) for basket in found} == {
                key for key, value in expected.items() if value.kind == "Basket"
            }
            seen = await visits.query(Visit.shopper_id.eq(shopper_id)).all()
            assert {key_of("Visit", (visit.shopper_id, visit.day, visit.n)): visit.pages for visit in seen} == {
                key: value.get("pages") for key, value in expected.items() if value.kind == "Visit"
            }
            notes = await memos.query(Memo.pk.eq(partition), consistent=True).all()
            assert {(memo.pk, memo.sk) for memo in notes} == {
                key for key, value in expected.items() if value.kind == "Memo"
            }
            assert await memos.count(Memo.pk.eq(partition)) == len(notes)
            shopper = await self.client.model(Shopper).get(Shopper.shopper_id.eq(shopper_id), consistent=True)
            profile = reference.get((partition, "PROFILE"))
            assert (shopper is not None) == (profile is not None and profile.kind == "Shopper")
            assert await memos.get(Memo.pk.eq(partition), Memo.sk.eq("PROFILE"), consistent=True) is None, (
                "a shopper's item is not a memo"
            )
        everything = await memos.scan(consistent=True).all()
        assert {(memo.pk, memo.sk) for memo in everything} == {
            key for key, value in reference.items() if value.kind == "Memo"
        }
        for status in STATUSES:
            indexed = await baskets.query(Basket.status.eq(status), index=Basket.by_status).all()
            expected_ranks = sorted(
                value.get("total")
                for value in reference.values()
                if value.kind == "Basket" and value.get("status") == status
            )
            assert [basket.total for basket in indexed] == expected_ranks


TestSingleTable = SingleTableMachine.TestCase
TestSingleTable.settings = machine_settings(25)


class RuledSingleTableMachine(SingleTableMachine):
    """The same operations on models with a hook: ``patch()`` reads the item, changes it and saves it."""

    whole = True


TestRuledSingleTable = RuledSingleTableMachine.TestCase
TestRuledSingleTable.settings = machine_settings(25)


def test_a_transactions_update_after_a_cut_one_that_was_applied_is_canceled() -> None:
    """The steps of #445: the reference model expected the transaction to succeed (docs/guides/transactions.md)."""
    machine = SingleTableMachine()
    try:
        held = Held("fresh basket", new_instance("Basket", ("s1", "b1"), stored("Basket", status="open", total=0)))
        chosen = (Action("status", "open"),)
        machine.fault = "cancel_after_call_1"
        machine.attempt(Operation([machine.instance_step("update", held, chosen=chosen, upsert=True)]))
        assert [pending.kind for pending in held.pending] == ["update"], "the cut update was applied"
        shoppers = [
            Step("create", "Shopper", (name,), held=Held(name, new_instance("Shopper", (name,), values)), values=values)
            for name in ("s1", "s2")
            for values in (stored("Shopper", name="", credit=0),)
        ]
        before = machine.reference
        machine.attempt(Operation([*shoppers, machine.instance_step("update", held, chosen=chosen)], transaction=True))
        assert machine.reference == before, "the transaction was canceled as a whole"
        machine.consistent()
    finally:
        machine.teardown()
