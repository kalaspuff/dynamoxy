"""Registries and caches that threads share: what another thread changes while a call reads them."""

from __future__ import annotations

import sys
import threading
from collections.abc import Iterator
from datetime import date, timedelta
from typing import Annotated, Any

import pytest

import dynamoxy
from dynamoxy import Attr, Model, events, partition_key, sort_key, testing
from dynamoxy.middleware import HookRegistry
from dynamoxy.schema import schema_of


def test_an_event_route_computed_while_a_hook_is_added_does_not_lose_the_hook(monkeypatch: Any) -> None:
    dispatcher = events.EventDispatcher(dynamoxy.LoggingConfig(enabled=False))
    calls: list[str] = []
    dispatcher.subscribe("operation.*", lambda event: calls.append("first"))
    level = dispatcher.level
    added = False

    def level_and_subscribe(kind: events.EventKind) -> str:
        nonlocal added
        if not added:  # another thread subscribes after this one matched the hooks
            added = True
            dispatcher.subscribe("operation.*", lambda event: calls.append("second"))
        return level(kind)

    monkeypatch.setattr(dispatcher, "level", level_and_subscribe)
    dispatcher.emit(events.EventKind.OPERATION_SUCCEEDED, "one")
    calls.clear()
    dispatcher.emit(events.EventKind.OPERATION_SUCCEEDED, "two")
    assert calls == ["first", "second"]


def test_lifecycle_hooks_matched_while_a_hook_is_added_do_not_lose_the_hook(monkeypatch: Any) -> None:
    registry = HookRegistry()

    class Saved(Model, table="thread-safety-saved"):
        pk: Attr[str] = partition_key()

    matching = registry._matching
    added = False

    def match_and_add(point: Any, model: type[Any]) -> tuple[Any, ...]:
        nonlocal added
        hooks = matching(point, model)
        if not added:  # another thread adds a hook after this one matched
            added = True
            registry.add("before_save", lambda instance, context: None)
        return hooks

    monkeypatch.setattr(registry, "_matching", match_and_add)
    assert not registry.has("before_save", Saved)  # computed before the hook was added
    assert registry.has("before_save", Saved), "the hook added meanwhile runs from the next call on"


def test_models_declared_in_one_thread_while_another_reads_the_claims() -> None:
    class Rest(Model, table="thread-safety-shared"):
        pk: Attr[str] = partition_key()
        sk: Attr[str] = sort_key()

    errors: list[BaseException] = []
    done = threading.Event()

    def read() -> None:
        try:
            while not done.is_set():
                schema_of(Rest).rest_claims()
        except BaseException as error:
            errors.append(error)

    reader = threading.Thread(target=read)
    reader.start()
    try:
        for index in range(200):
            type(Model)(
                f"Claimed{index}",
                (Model,),
                {"__annotations__": {"pk": "Attr[str]", "sk": "Attr[str]"}, "pk": partition_key(), "sk": sort_key()},
                table="thread-safety-shared",
                entity=f"Claimed{index}",
            )
    finally:
        done.set()
        reader.join()
    assert errors == []
    claims = schema_of(Rest).rest_claims()
    assert claims is not None
    assert len(claims.typed["_type"]) == 200


async def test_a_model_without_an_entity_reads_beside_more_than_100_entity_models() -> None:
    class Plain(Model, table="many-models"):
        pk: Attr[str] = partition_key()
        sk: Attr[str] = sort_key()

    models = [
        type(Model)(
            f"Many{index}",
            (Model,),
            {"__annotations__": {"pk": "Attr[str]", "sk": "Attr[str]"}, "pk": partition_key(), "sk": sort_key()},
            table="many-models",
            entity=f"Many{index}",
        )
        for index in range(150)
    ]
    client = testing.memory_client(tables=(Plain,))
    await client.model(Plain).put(Plain(pk="p", sk="plain"))
    for index in (0, 120, 149):
        await client.model(models[index]).put(models[index](pk="p", sk=f"many{index}"))
    assert [plain.sk for plain in await client.model(Plain).query(Plain.pk.eq("p")).all()] == ["plain"]
    assert [plain.sk for plain in await client.model(Plain).scan().all()] == ["plain"]
    collection = client.collection(*models)
    assert sorted(type(item).__name__ for item in await collection.query(dynamoxy.F("pk").eq("p")).all()) == [
        "Many0",
        "Many120",
        "Many149",
    ]
    assert len(await collection.scan().all()) == 3


@pytest.fixture
def eager_threads() -> Iterator[None]:
    """Threads take turns after every few instructions, as they may at any time."""
    interval = sys.getswitchinterval()
    sys.setswitchinterval(1e-6)
    yield
    sys.setswitchinterval(interval)


def test_a_class_that_changes_while_its_schema_is_built_is_read_again(monkeypatch: Any) -> None:
    # Without a GIL, another thread's first use can do so in the middle of typing.get_type_hints().
    class User(Model, table="thread-safety-again"):
        pk: Attr[str] = partition_key()

    build = User.__dict__.get("__dynamoxy_build_schema__") or User.__dynamoxy_build_schema__
    failures = [RuntimeError("dictionary changed size during iteration")] * 2

    def fail_first() -> Any:
        if failures:
            raise failures.pop()
        return build()

    monkeypatch.setattr(User, "__dynamoxy_build_schema__", fail_first)
    assert schema_of(User).fields.keys() == {"pk"}

    class Wrong(Model, table="thread-safety-wrong"):
        pk: Attr[str] = partition_key()

    def fail() -> Any:
        raise RuntimeError("the application's own")

    monkeypatch.setattr(Wrong, "__dynamoxy_build_schema__", fail)
    with pytest.raises(RuntimeError, match="the application's own"):
        schema_of(Wrong)


def new_model() -> type[Any]:
    class User(Model, table="thread-safety-new"):
        pk: Attr[str] = partition_key()
        email: Attr[str]
        by_email = dynamoxy.GlobalIndex("by_email", partition_key="email")

        @dynamoxy.before_save
        def lower(self) -> None:
            self.email = self.email.lower()

    return User


def new_pydantic_model() -> type[Any]:
    class User(dynamoxy.PydanticModel, table="thread-safety-new"):
        pk: Annotated[str, dynamoxy.PartitionKey()]
        email: str
        by_email = dynamoxy.GlobalIndex("by_email", partition_key="email")

    return User


@pytest.mark.parametrize("declare", [new_model, new_pydantic_model])
def test_threads_that_use_a_new_model_at_once_share_one_schema(eager_threads: None, declare: Any) -> None:
    for _ in range(60):
        model = declare()
        found: list[Any] = []
        start = threading.Barrier(6)

        def use(model: type[Any] = model, found: list[Any] = found, start: threading.Barrier = start) -> None:
            start.wait()
            try:
                found.append(schema_of(model))
            except Exception as error:  # "dictionary changed size during iteration"
                found.append(error)

        threads = [threading.Thread(target=use) for _ in range(6)]
        for thread in threads:
            thread.start()
        for thread in threads:
            thread.join()
        assert found == [schema_of(model)] * 6


async def test_values_that_another_thread_changes_while_they_are_written_are_stored_whole(eager_threads: None) -> None:
    # Without a GIL (PYTHON_GIL=0 on a free-threaded build) this raised a PanicException.
    client = testing.memory_client()
    table = client.table("thread-safety-values")
    await table.create(partition_key=("pk", "S"))
    members: dict[str, Any] = {"a": 1}
    elements: list[int] = [1]
    names: set[str] = {"x"}
    ring = list(range(40))
    done = threading.Event()

    def change() -> None:
        number = 0
        while not done.is_set():
            number += 1
            members[f"k{number % 50}"] = number
            members.pop(f"k{number * 7 % 50}", None)
            elements.append(number)
            del elements[:-30]
            names.add(str(number % 40))
            names.discard(str(number % 39))
            ring.append(ring.pop(0))

    changing = threading.Thread(target=change)
    changing.start()
    try:
        for _ in range(300):
            await table.put({"pk": "p", "members": members, "elements": elements, "names": names, "ring": ring})
            stored = await table.get({"pk": "p"})
            assert stored is not None
            first = stored["ring"][0]
            # 39 elements between the pop and the append
            assert stored["ring"] == [(first + index) % 40 for index in range(len(stored["ring"]))]
            assert len(stored["ring"]) in (39, 40)
    finally:
        done.set()
        changing.join()
    stored = await table.get({"pk": "p"})
    assert stored is not None
    assert stored["members"]["a"] == 1
    assert "x" in stored["names"]
    assert len(stored["elements"]) in (0, 30, 31)
    await client.close()


async def test_fields_that_another_thread_changes_while_they_are_written_are_stored_whole(eager_threads: None) -> None:
    class Shared(Model, table="thread-safety-fields"):
        pk: Attr[str] = partition_key()
        days: Attr[list[date]]
        moments: Attr[set[date]]
        by_name: Attr[dict[str, date]]
        labels: Attr[dict[str, str]]  # these are stored as they are
        tags: Attr[set[str]]
        ring: Attr[list[int]]
        document: Attr[dynamoxy.JsonValue]

    client = testing.memory_client(tables=(Shared,))
    first_day = date(2026, 1, 1)
    shared = Shared(
        pk="p",
        days=[first_day + timedelta(days=index) for index in range(40)],
        moments={first_day},
        by_name={"a": first_day},
        labels={"a": "x"},
        tags={"a"},
        ring=list(range(40)),
        document={"ring": list(range(40))},
    )
    days, moments, by_name = shared.days, shared.moments, shared.by_name  # its own, which it writes
    labels, tags, numbered = shared.labels, shared.tags, shared.ring
    document: Any = shared.document
    done = threading.Event()

    def change() -> None:
        ring = document["ring"]
        number = 0
        while not done.is_set():
            number += 1
            days.append(days.pop(0))
            ring.append(ring.pop(0))
            moments.add(first_day + timedelta(days=number % 50))
            moments.discard(first_day + timedelta(days=number * 7 % 49 + 1))
            by_name[f"k{number % 50}"] = first_day
            by_name.pop(f"k{number * 7 % 50}", None)
            labels[f"k{number % 50}"] = "y"
            labels.pop(f"k{number * 7 % 50}", None)
            tags.add(f"k{number % 50}")
            tags.discard(f"k{number * 7 % 50}")
            numbered.append(numbered.pop(0))
            document[f"k{number % 50}"] = number
            document.pop(f"k{number * 7 % 50}", None)

    changing = threading.Thread(target=change)
    changing.start()
    try:
        for _ in range(100):
            await client.model(Shared).put(shared)
            stored = await client.model(Shared).get(Shared.pk.eq("p"))
            assert stored is not None
            numbers = [(day - first_day).days for day in stored.days]
            assert numbers == [(numbers[0] + index) % 40 for index in range(len(numbers))]
            assert len(numbers) in (39, 40)  # 39 between the pop and the append
            assert first_day in stored.moments
            assert stored.by_name["a"] == first_day
            assert stored.labels["a"] == "x"
            assert "a" in stored.tags
            assert stored.ring == [(stored.ring[0] + index) % 40 for index in range(len(stored.ring))]
            stored_document: Any = stored.document
            ring = stored_document["ring"]
            assert ring == [(ring[0] + index) % 40 for index in range(len(ring))]
    finally:
        done.set()
        changing.join()
    await client.close()
