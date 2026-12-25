"""``Repository.rewrite()``: backfills that lose no other writer's change, and continue where they stopped (#194)."""

from __future__ import annotations

import asyncio
import copy
import dataclasses
import hashlib
import time
import uuid
from collections.abc import Awaitable, Callable
from datetime import datetime
from decimal import Decimal
from typing import Annotated, Any

import pydantic
import pytest

import dynamoxy
from dynamoxy import (
    Attr,
    F,
    Model,
    PartitionKey,
    PydanticModel,
    field,
    partition_key,
    sort_key,
    testing,
    updated_at,
    version,
)
from dynamoxy.repository import Repository
from tests.conftest import ClientFactory
from tests.models import Customer, Order


class Note(Model, table="rewrite-notes"):
    """No version: what protects a concurrent write is the comparison of its attributes."""

    note_id: Attr[str] = partition_key()
    text: Attr[str] = field(default="")
    level: Attr[int] = field(default=0)
    labels: Attr[list[str]] = field(default_factory=list)
    extra: Attr[dict[str, Any]] = field(default_factory=dict)


class Doc(Model, table="rewrite-docs"):
    """A version, a unique value and timestamps."""

    doc_id: Attr[str] = partition_key()
    slug: Attr[str] = field(unique=True, max_length=20)
    level: Attr[int] = field(default=0, le=100)
    created_at: Attr[Any] = dynamoxy.created_at()
    version: Attr[str] = version()


class Entry(Model, table="rewrite-entries"):
    log: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    level: Attr[int] = field(default=0)


class PydanticNote(PydanticModel, table="rewrite-pydantic-notes"):
    note_id: Annotated[str, PartitionKey()]
    level: int = 0


@pytest.fixture
async def notes(client: dynamoxy.Client) -> Repository[Note]:
    await client.create_tables(Note, Doc, Entry, PydanticNote)
    return client.model(Note)


@pytest.fixture
async def docs(notes: Repository[Note]) -> Repository[Doc]:
    return notes.client.model(Doc)


async def store(repository: Repository[Any], count: int) -> None:
    for number in range(count):
        await repository.create(repository.model_class(note_id=f"n{number}"))


async def stored(repository: Repository[Any]) -> dict[str, dict[str, Any]]:
    """The raw items by partition key, without write ids."""
    name = repository.schema._key_attributes[0]
    items = await repository.table.scan(consistent=True).all()
    return {item[name]: {key: value for key, value in item.items() if key != "_wid"} for item in items}


def raise_level[M: (Note, Doc, Entry, PydanticNote)](item: M) -> M | None:
    if item.level:
        return None
    item.level = 1
    return item


def counts(result: dynamoxy.RewriteResult) -> tuple[int, int, int, int]:
    return result.read, result.written, result.skipped, result.failed


@pytest.mark.parametrize("page_size", [1, 3, 100])
@pytest.mark.parametrize("segments", [None, 4])
async def test_every_item_is_transformed_and_none_leaves_it(
    notes: Repository[Note], segments: int | None, page_size: int
) -> None:
    await store(notes, 12)
    await notes.update(Note.note_id.eq("n3"), Note.level.set(7))
    before = await stored(notes)
    with testing.capture_events(notes.client, "rewrite.*") as events:
        result = await notes.rewrite(raise_level, segments=segments, page_size=page_size)
    assert counts(result) == (12, 11, 1, 0)
    assert result.cursor is None
    after = await stored(notes)
    assert after.pop("n3") == before.pop("n3")
    assert {item["level"] for item in after.values()} == {1}
    assert events[-1].kind is dynamoxy.EventKind.REWRITE_FINISHED
    assert {event.kind.value for event in events[:-1]} == {"rewrite.progress"}
    assert dict(events[-1].fields).items() >= {"model": "Note", "read": 12, "written": 11, "failed": 0}.items()
    assert counts(await notes.rewrite(raise_level, segments=segments)) == (12, 0, 12, 0)


async def test_async_transforms_replaced_copies_and_pydantic_models(notes: Repository[Note]) -> None:
    await store(notes, 3)

    async def upgrade(note: Note) -> Note:
        await asyncio.sleep(0)
        return note.__replace__(text="new")

    assert counts(await notes.rewrite(upgrade)) == (3, 3, 0, 0)
    assert {item["text"] for item in (await stored(notes)).values()} == {"new"}

    pydantic_notes = notes.client.model(PydanticNote)
    await store(pydantic_notes, 3)
    assert counts(await pydantic_notes.rewrite(lambda note: note.model_copy(update={"level": 2}))) == (3, 3, 0, 0)
    assert {item["level"] for item in (await stored(pydantic_notes)).values()} == {2}


async def test_versions_guards_timestamps_and_undeclared_attributes_behave_as_save_documents(
    docs: Repository[Doc],
) -> None:
    for number in range(3):
        await docs.create(Doc(doc_id=f"d{number}", slug=f"s{number}"))
    await docs.table.update({"doc_id": "d0"}, dynamoxy.F("legacy").set("kept"))
    before = await stored(docs)

    def rename(doc: Doc) -> Doc:
        doc.slug = f"new-{doc.doc_id}"
        return doc

    assert counts(await docs.rewrite(rename, segments=2)) == (3, 3, 0, 0)
    after = await stored(docs)
    for key in ("d0", "d1", "d2"):
        assert after[key]["version"] != before[key]["version"]
        assert after[key]["created_at"] == before[key]["created_at"]
        assert after[key]["slug"] == f"new-{key}"
    assert after["d0"]["legacy"] == "kept"
    assert (await docs.verify_unique()).ok


async def test_only_the_items_of_the_model_are_rewritten(client: dynamoxy.Client) -> None:
    await client.create_tables(Customer, Order)
    customers = client.model(Customer)
    await customers.create(Customer(customer_id="c1", name="ada"))
    await client.table("app").put({"pk": "CUSTOMER#c1", "sk": "ORDER#o1", "_type": "Order"})
    seen: list[type] = []

    def capitalize(customer: Customer) -> Customer:
        seen.append(type(customer))
        customer.name = customer.name.title()
        return customer

    assert counts(await customers.rewrite(capitalize, page_size=1)) == (1, 1, 0, 0)
    assert seen == [Customer]


# ---- other writers --------------------------------------------------------------------------


def before_each_write(
    client: dynamoxy.Client, action: Callable[[dict[str, Any]], Awaitable[object]], times: int = 1
) -> None:
    """Runs ``action`` on the item a write of ``client`` is about to replace, right before it is sent."""
    left = times

    async def race(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal left
        item = None
        if request.operation == "UpdateItem":
            item = request.params["key"]
        elif request.operation == "TransactWriteItems":
            item = next(op["item"] for op in request.params["transact_items"] if "doc_id" in op.get("item", {}))
        if item is not None and left:
            left -= 1
            await action(item)
        return await call_next(request)

    client.use(race)


@pytest.fixture
async def others(client_factory: ClientFactory, notes: Repository[Note]) -> dynamoxy.Client:
    """Another process: a client of the same tables, without the race middleware."""
    client = notes.client
    if client.backend == "memory":
        return testing.memory_client(store=client.store)
    return client_factory()


async def test_an_item_deleted_before_the_write_does_not_come_back(
    notes: Repository[Note], docs: Repository[Doc], others: dynamoxy.Client
) -> None:
    await store(notes, 3)
    before_each_write(notes.client, lambda item: others.model(Note).delete(Note.note_id.eq(item["note_id"])))
    result = await notes.rewrite(raise_level)
    assert counts(result) == (3, 2, 1, 0)
    assert len(await stored(notes)) == 2

    await docs.create(Doc(doc_id="d1", slug="s1"))
    before_each_write(docs.client, lambda item: others.model(Doc).delete(Doc.doc_id.eq(item["doc_id"])))
    assert counts(await docs.rewrite(raise_level)) == (1, 0, 1, 0)
    assert await stored(docs) == {}, "neither the item nor its guard item came back"


async def test_an_item_deleted_during_the_transform_does_not_come_back(notes: Repository[Note]) -> None:
    await store(notes, 2)

    async def slow(note: Note) -> Note:
        await notes.table.delete({"note_id": note.note_id})
        return note

    assert counts(await notes.rewrite(slow)) == (2, 0, 2, 0)
    assert await stored(notes) == {}


@pytest.mark.parametrize("write_ids", [True, False])
async def test_a_concurrent_update_of_a_model_without_a_version_is_kept(
    notes: Repository[Note], others: dynamoxy.Client, write_ids: bool
) -> None:
    await store(notes, 3)
    if not write_ids:
        for number in range(3):
            await notes.table.update({"note_id": f"n{number}"}, dynamoxy.F("_wid").remove())
    raced: list[str] = []

    async def update(item: dict[str, Any]) -> None:
        raced.append(item["note_id"])
        if write_ids:
            await others.model(Note).update(Note.note_id.eq(item["note_id"]), Note.text.set("theirs"))
        else:  # not a model's write: it leaves the write id as it is
            await others.table("rewrite-notes").update({"note_id": item["note_id"]}, dynamoxy.F("text").set("theirs"))

    before_each_write(notes.client, update, times=2)
    seen: list[str] = []

    def transform(note: Note) -> Note:
        seen.append(note.text)
        note.level = 1
        return note

    assert counts(await notes.rewrite(transform)) == (3, 3, 0, 0)
    items = await stored(notes)
    assert {item["level"] for item in items.values()} == {1}
    assert {key: item["text"] for key, item in items.items() if key in raced} == dict.fromkeys(raced, "theirs")
    assert seen.count("theirs") >= 1, "the transform saw the other writer's item"


async def test_each_kind_of_concurrent_change_of_an_item_without_a_version_is_seen(
    notes: Repository[Note], others: dynamoxy.Client
) -> None:
    table = others.table("rewrite-notes")
    changes = {
        "a field changed": dynamoxy.F("level").set(5),
        "a field added": dynamoxy.F("extra").set({"by": "them"}),
        "a nested value changed": dynamoxy.F("labels").set(["x", "y"]),
        "a field removed": dynamoxy.F("text").remove(),
        "an undeclared attribute changed": dynamoxy.F("legacy").set(2),
        "an undeclared attribute removed": dynamoxy.F("legacy").remove(),
    }
    for number, (what, action) in enumerate(changes.items()):
        key = {"note_id": f"n{number}"}
        await notes.table.put({**key, "text": "t", "level": 0, "labels": ["x"], "legacy": 1, "nothing": None})
        calls = 0

        async def transform(
            note: Note, key: dict[str, Any] = key, action: dynamoxy.UpdateAction = action
        ) -> Note | None:
            nonlocal calls
            if note.note_id != key["note_id"]:
                return None
            calls += 1
            if calls == 1:
                await table.update(key, action)
            note.labels.append("mine")  # in place: what was read is compared, not this
            return note

        assert (await notes.rewrite(transform)).written == 1, what
        assert calls == 2, what
        expected: dict[str, Any] = {**key, "text": "t", "level": 0, "labels": ["x"], "legacy": 1, "nothing": None}
        name = str(action.path.elements[0])
        if action.kind == "REMOVE":
            expected.pop(name)
        else:
            expected[name] = {"level": 5, "extra": {"by": "them"}, "labels": ["x", "y"], "legacy": 2}[name]
        expected["labels"] = [*expected["labels"], "mine"]
        found = (await stored(notes))[key["note_id"]]
        assert {name: value for name, value in found.items() if value not in ("", {})} == {
            name: value for name, value in expected.items() if value not in ("", {})
        }, what


async def test_nested_values_changed_in_place_are_not_a_conflict(notes: Repository[Note]) -> None:
    await notes.create(Note(note_id="n1", extra={"deep": {"n": 1}}, labels=["a"]))
    calls = 0

    def change(note: Note) -> Note:
        nonlocal calls
        calls += 1
        note.extra["deep"]["n"] = 2
        note.labels.append("b")
        return copy.deepcopy(note) if calls % 2 else note

    for expected in (1, 2):
        assert counts(await notes.rewrite(change)) == (1, 1, 0, 0)
        assert calls == expected
    assert (await stored(notes))["n1"]["extra"] == {"deep": {"n": 2}}


async def test_an_after_load_hook_that_upgrades_nested_values_is_not_a_conflict(client: dynamoxy.Client) -> None:
    class Profile(Model, table="rewrite-profiles"):
        profile_id: Attr[str] = partition_key()
        level: Attr[int] = field(default=0)
        extra: Attr[dict[str, Any]] = field(default_factory=dict)

        @dynamoxy.after_load
        def upgrade(self) -> None:
            address = self.extra["address"]
            if "zip" in address:
                address["postal_code"] = address.pop("zip")

    await client.create_tables(Profile)
    profiles = client.model(Profile)
    for number in range(3):
        await profiles.table.put({"profile_id": f"p{number}", "level": 0, "extra": {"address": {"zip": "1"}}})

    # Another writer changes p1 before its write: it is read again, and upgraded again.
    raced: list[str] = []

    async def transform(profile: Profile) -> Profile:
        if profile.profile_id == "p1" and not raced:
            raced.append(profile.profile_id)
            await profiles.table.update({"profile_id": "p1"}, dynamoxy.F("level").set(5))
        if profile.profile_id == "p2":  # what the hook changes is not in the stored copy the write compares
            await profiles.update(profile, Profile.level.add(1))
        return profile

    assert counts(await profiles.rewrite(transform)) == (3, 3, 0, 0)
    after = await stored(profiles)
    assert [item["extra"] for item in after.values()] == [{"address": {"postal_code": "1"}}] * 3
    assert (after["p1"]["level"], after["p2"]["level"]) == (5, 1)


async def test_an_item_with_many_attributes_is_rewritten(notes: Repository[Note]) -> None:
    many = {f"attribute-{number}.x": number for number in range(400)}
    await notes.table.put({"note_id": "n1", **many})
    assert counts(await notes.rewrite(raise_level)) == (1, 1, 0, 0)
    item = (await stored(notes))["n1"]
    assert item["level"] == 1
    assert many.items() <= item.items()


async def test_a_versioned_item_changed_meanwhile_is_transformed_again(
    docs: Repository[Doc], others: dynamoxy.Client
) -> None:
    await docs.create(Doc(doc_id="d1", slug="s1"))
    theirs = others.model(Doc)
    before_each_write(
        docs.client, lambda item: theirs.update(Doc.doc_id.eq("d1"), Doc.level.increment(10), Doc.slug.set("theirs"))
    )

    def add_one(doc: Doc) -> Doc:
        doc.level += 1
        return doc

    assert counts(await docs.rewrite(add_one)) == (1, 1, 0, 0)
    assert (await stored(docs))["d1"]["level"] == 11
    assert (await docs.verify_unique()).ok


async def test_a_versioned_item_changed_by_another_application_is_transformed_again(
    docs: Repository[Doc], others: dynamoxy.Client
) -> None:
    # An application that is not dynamoxy's (an older one, with boto3) changes neither the version
    # nor the write id: only the attributes tell.
    await docs.create(Doc(doc_id="d1", slug="s1"))
    table = others.table("rewrite-docs")
    before_each_write(docs.client, lambda item: table.update({"doc_id": "d1"}, dynamoxy.F("level").set(5)))

    def add_one(doc: Doc) -> Doc:
        doc.level += 1
        return doc

    assert counts(await docs.rewrite(add_one)) == (1, 1, 0, 0)
    assert (await stored(docs))["d1"]["level"] == 6


async def test_a_versioned_model_protects_items_stored_before_it_had_a_version(
    docs: Repository[Doc], others: dynamoxy.Client
) -> None:
    await docs.table.put({"doc_id": "d1", "slug": "s1", "level": 0, "created_at": "2026-01-01T00:00:00.000000+00:00"})
    await docs.repair_unique()
    before_each_write(
        docs.client, lambda item: others.table("rewrite-docs").update({"doc_id": "d1"}, dynamoxy.F("level").set(5))
    )

    def add_one(doc: Doc) -> Doc:
        doc.level += 1
        return doc

    assert counts(await docs.rewrite(add_one)) == (1, 1, 0, 0)
    assert (await stored(docs))["d1"]["level"] == 6


async def test_an_item_that_keeps_changing_fails_after_some_attempts(
    notes: Repository[Note], others: dynamoxy.Client
) -> None:
    await store(notes, 2)
    theirs = others.model(Note)
    hot = (await notes.scan().all())[0].note_id

    async def update(item: dict[str, Any]) -> None:
        if item["note_id"] == hot:
            await theirs.update(Note.note_id.eq(hot), Note.extra.set({"now": time.time_ns()}))

    before_each_write(notes.client, update, times=1000)
    with pytest.raises(dynamoxy.ConditionalCheckFailedError) as caught:
        await notes.rewrite(raise_level)
    assert "a before_save hook or an overridden save() writes it itself" in caught.value.__notes__[0]
    failures: list[tuple[type, str]] = []
    result = await notes.rewrite(raise_level, on_error=lambda error, note: failures.append((type(error), note.note_id)))
    assert (result.failed, result.read) == (1, 2)
    assert failures == [(dynamoxy.ConditionalCheckFailedError, hot)]
    assert (await stored(notes))[hot]["level"] == 0


async def test_a_transform_that_writes_the_instance_itself_is_no_conflict(notes: Repository[Note]) -> None:
    await store(notes, 1)
    calls = 0

    async def transform(note: Note) -> Note:
        nonlocal calls
        calls += 1
        await note.increment(Note.level)
        note.text = "after"
        return note

    assert counts(await notes.rewrite(transform)) == (1, 1, 0, 0)
    assert calls == 1
    assert (await stored(notes))["n0"] == {"note_id": "n0", "level": 1, "text": "after", "labels": [], "extra": {}}


async def test_a_transform_may_copy_the_item_elsewhere_or_write_nothing() -> None:
    class Bare(Model, table="rewrite-bare", write_ids=False):
        note_id: Attr[str] = partition_key()
        level: Attr[int] = field(default=0)

    async with testing.memory_client(tables=(Bare,)) as here, testing.memory_client(tables=(Bare,)) as there:
        items = here.model(Bare)
        await items.create(Bare(note_id="1"))

        async def transform(item: Bare) -> Bare:
            await there.model(Bare).put(item.copy())  # the table of the same name in another region
            await items.patch(Bare.note_id.eq("1"), {}, fields=[Bare.level])
            item.level += 1
            return item

        assert counts(await items.rewrite(transform)) == (1, 1, 0, 0)
        assert (await stored(items))["1"]["level"] == 1
        assert (await stored(there.model(Bare)))["1"]["level"] == 0


class Tally(Model, table="rewrite-notes", write_ids=False):
    """A version, and no write id."""

    note_id: Attr[str] = partition_key()
    level: Attr[int] = field(default=0)
    extra: Attr[dict[str, Any]] = field(default_factory=dict)
    ratios: Attr[list[float]] = field(default_factory=list)
    version: Attr[str] = version()


async def test_a_versioned_instance_that_a_transform_writes_and_then_changes_in_place_is_no_conflict(
    notes: Repository[Note],
) -> None:
    tallies = notes.client.model(Tally)
    await tallies.create(Tally(note_id="n0", extra={"a": {"c": 1}}))

    async def transform(tally: Tally) -> Tally:
        await tally.increment(Tally.level)
        tally.extra["a"]["c"] = 2  # after its own write
        return tally

    assert counts(await tallies.rewrite(transform)) == (1, 1, 0, 0)
    item = (await stored(tallies))["n0"]
    assert (item["level"], item["extra"]) == (1, {"a": {"c": 2}})


@pytest.mark.parametrize("attribute", ["extra", "ratios"])
async def test_another_applications_change_after_the_transforms_own_write_is_kept(
    notes: Repository[Note], attribute: str
) -> None:
    tallies = notes.client.model(Tally)
    await tallies.create(Tally(note_id="n0", extra={"a": 1}, ratios=[1.1]))
    theirs: Any = {"extra": {"a": 2}, "ratios": [Decimal("2.2")]}[attribute]
    calls = 0

    async def transform(tally: Tally) -> Tally:
        nonlocal calls
        calls += 1
        tally.level += 1
        await tally.save()
        if calls == 1:  # it leaves the version
            await tallies.table.update({"note_id": "n0"}, F(attribute).set(theirs))
        tally.level += 1
        return tally

    assert counts(await tallies.rewrite(transform)) == (1, 1, 0, 0)
    assert (calls, (await stored(tallies))["n0"][attribute]) == (2, theirs)


async def test_a_transform_that_writes_an_instance_without_write_ids_is_no_conflict(notes: Repository[Note]) -> None:
    tallies = notes.client.model(Tally)
    await store(tallies, 1)
    calls = 0

    async def transform(tally: Tally) -> Tally:
        nonlocal calls
        calls += 1
        await tally.increment(Tally.level)
        return tally

    assert counts(await tallies.rewrite(transform)) == (1, 0, 1, 0), "nothing was left to write"
    assert calls == 1
    assert (await stored(tallies))["n0"]["level"] == 1


class NewerNote(Model, table="rewrite-notes"):
    """:class:`Note` in the version of the application deployed next."""

    note_id: Attr[str] = partition_key()
    plan: Attr[str | None] = field(default=None)


@pytest.mark.parametrize(
    "how", ["save", "update", "update_by_key", "batch_put", "batch_writer", "tx_save", "tx_put", "tx_update"]
)
async def test_an_attribute_that_any_model_write_added_is_kept(
    notes: Repository[Note], others: dynamoxy.Client, how: str
) -> None:
    # The model that is rewritten does not declare it: only the write id tells (ADR 0016).
    await store(notes, 1)
    theirs = others.model(NewerNote)

    async def write(item: dict[str, Any]) -> None:
        note = await theirs.get_or_raise(NewerNote.note_id.eq("n0"), consistent=True)
        note.plan = "theirs"
        if how == "save":
            await theirs.save(note)
        elif how == "update":
            await theirs.update(note, NewerNote.plan.set("theirs"))
        elif how == "update_by_key":
            await theirs.update(NewerNote.note_id.eq("n0"), NewerNote.plan.set("theirs"))
        elif how == "batch_put":
            await theirs.batch_put([note])
        elif how == "batch_writer":
            async with others.batch_writer() as batch:
                await batch.put(note)
        else:
            async with others.transaction() as tx:
                if how == "tx_save":
                    tx.save(note)
                elif how == "tx_put":
                    tx.put(note)
                else:
                    tx.update(note, NewerNote.plan.set("theirs"))

    before_each_write(notes.client, write)
    assert counts(await notes.rewrite(raise_level)) == (1, 1, 0, 0)
    item = (await stored(notes))["n0"]
    assert (item["plan"], item["level"]) == ("theirs", 1)


async def test_batch_writes_store_new_write_ids(notes: Repository[Note]) -> None:
    await store(notes, 2)
    loaded = sorted(await notes.scan(consistent=True).all(), key=lambda note: note.note_id)
    seen = {item["_wid"] for item in await notes.table.scan(consistent=True).all()}
    await notes.batch_put(loaded)
    after = {item["note_id"]: item["_wid"] for item in await notes.table.scan(consistent=True).all()}
    assert len({*seen, *after.values()}) == 4
    async with notes.client.batch_writer() as batch:
        await batch.put(loaded[0])
    again = {item["note_id"]: item["_wid"] for item in await notes.table.scan(consistent=True).all()}
    assert again["n0"] not in {*seen, *after.values()}
    assert again["n1"] == after["n1"]


# ---- items that do not decode, and failures --------------------------------------------------


class Member(Model, table="rewrite-members", entity="Member"):
    pk: Attr[str] = partition_key(template="USER#{email}")
    sk: Attr[uuid.UUID] = sort_key()
    email: Attr[str]
    age: Attr[int]


async def test_a_conversion_cannot_contradict_the_key(client: dynamoxy.Client) -> None:
    await client.create_tables(Member)
    members = client.model(Member)
    # Another writer's spelling of the sort key, which its codec reads but does not write.
    sort = "0A0B0C0D-0000-4000-8000-00000000000A"
    ada = {"pk": "USER#Ada@X.com", "sk": sort, "email": "Ada@X.com", "age": "41", "_type": "Member"}
    await members.table.put(ada)

    def lower(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> Member:
        return members.from_item({**item, "email": item["email"].lower(), "age": int(item["age"])})

    with pytest.raises(ValueError, match="cannot change keys"):
        await members.rewrite(lambda member: None, on_decode_error=lower)
    failures: list[Exception] = []
    result = await members.rewrite(
        lambda member: None, on_decode_error=lower, on_error=lambda error, member: failures.append(error)
    )
    assert counts(result) == (1, 0, 0, 1)
    assert [type(error) for error in failures] == [ValueError]
    assert await members.table.scan(consistent=True).all() == [ada]

    def convert(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> Member:
        return members.from_item({**item, "age": int(item["age"])})

    assert counts(await members.rewrite(lambda member: None, on_decode_error=convert)) == (1, 1, 0, 0)
    (item,) = await members.table.scan(consistent=True).all()
    assert (item["pk"], item["sk"], item["age"]) == ("USER#Ada@X.com", sort, 41)


class Measure(Model, table="rewrite-measures"):
    pk: Attr[str] = partition_key(template="N#{number}")
    number: Attr[Decimal]
    level: Attr[int] = field(default=0)


class Reading(Model, table="rewrite-readings"):
    pk: Attr[str] = partition_key(template="N#{number}")
    number: Attr[int] = field(from_key=True)
    level: Attr[int] = field(default=0)


async def test_a_conversion_keeps_a_key_that_its_template_would_spell_otherwise(client: dynamoxy.Client) -> None:
    await client.create_tables(Measure, Reading)
    measures, readings = client.model(Measure), client.model(Reading)
    failures: list[Exception] = []

    async def convert(step: int) -> dynamoxy.RewriteResult:
        def converted(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> Measure:
            number = item["number"] + step if isinstance(item.get("number"), int) else 7
            return measures.from_item({**item, "number": number, "level": int(item["level"])})

        return await measures.rewrite(
            lambda measure: None, on_decode_error=converted, on_error=lambda error, measure: failures.append(error)
        )

    # Another writer's spelling of the number 5: the item is still that of the key.
    await measures.table.put({"pk": "N#5.00", "number": 5, "level": "3"})
    assert counts(await convert(1)) == (1, 0, 0, 1)
    assert counts(await convert(0)) == (1, 1, 0, 0)
    assert [(item["pk"], item["level"]) for item in await measures.table.scan(consistent=True).all()] == [("N#5.00", 3)]
    await measures.table.delete({"pk": "N#5.00"})
    # What does not tell the number that the key was made from cannot say that it is the same.
    for unclear in ({"pk": "N#7.0"}, {"pk": "N#7.0", "number": "seven"}):
        await measures.table.put({**unclear, "level": "3"})
        assert counts(await convert(0)) == (1, 0, 0, 1)
        assert await measures.table.scan(consistent=True).all() == [{**unclear, "level": "3"}]
    assert {type(error) for error in failures} == {ValueError}

    await readings.table.put({"pk": "N#7", "level": "3"})
    result = await readings.rewrite(
        lambda reading: None,
        on_decode_error=lambda error, item: readings.from_item({**item, "level": int(item["level"])}),
    )
    assert counts(result) == (1, 1, 0, 0)


async def test_a_consistent_rewrite_reads_consistently(notes: Repository[Note]) -> None:
    await store(notes, 1)
    reads: list[bool] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "Scan":
            reads.append(request.params["consistent_read"])
        return await call_next(request)

    remove = notes.client.use(record)
    await notes.rewrite(raise_level, consistent=True)
    await notes.rewrite(raise_level)
    remove()
    assert reads == [True, False]


async def test_a_unique_value_converted_to_another_type_keeps_its_guard(docs: Repository[Doc]) -> None:
    # A number and its text have one guard item: a transaction cannot delete and put it.
    await docs.create(Doc(doc_id="d1", slug="5"))
    await docs.table.update({"doc_id": "d1"}, dynamoxy.F("slug").set(5))

    def convert(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> Doc:
        return docs.from_item({**item, "slug": str(item["slug"])})

    assert counts(await docs.rewrite(lambda doc: None, on_decode_error=convert)) == (1, 1, 0, 0)
    assert (await stored(docs))["d1"]["slug"] == "5"
    assert (await docs.verify_unique()).ok
    with pytest.raises(dynamoxy.UniqueConstraintError):
        await docs.create(Doc(doc_id="d2", slug="5"))


async def test_what_on_decode_error_raises_ends_the_rewrite(notes: Repository[Note]) -> None:
    # There is no instance to give to on_error: the handler returns None for what it cannot convert.
    await notes.table.put({"note_id": "bad", "level": "high", "text": 7})
    failures: list[Exception] = []

    def convert(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> Note:
        return notes.from_item({**item, "level": 9})  # its text does not decode either

    def careful(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> Note | None:
        try:
            return convert(error, item)
        except dynamoxy.ItemDecodeError:
            return None

    with pytest.raises(dynamoxy.ItemDecodeError):
        await notes.rewrite(raise_level, on_decode_error=convert, on_error=lambda error, note: failures.append(error))
    assert failures == []
    assert counts(await notes.rewrite(raise_level, on_decode_error=careful)) == (1, 0, 0, 1)


async def test_a_validator_that_changes_nested_values_of_an_undecodable_item_is_no_conflict(
    client: dynamoxy.Client,
) -> None:
    class Profile(PydanticModel, table="rewrite-pydantic-profiles"):
        profile_id: Annotated[str, PartitionKey()]
        address: dict[str, str]
        level: int

        @pydantic.field_validator("address", mode="before")
        @classmethod
        def upgrade(cls, value: Any) -> Any:
            if "zip" in value:
                value["postal_code"] = value.pop("zip")
            return value

    await client.create_tables(Profile)
    profiles = client.model(Profile)
    await profiles.table.put({"profile_id": "p1", "address": {"zip": "1"}, "level": "high"})
    seen: list[dict[str, Any]] = []

    def convert(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> Profile:
        seen.append(copy.deepcopy(item["address"]))
        return profiles.from_item({**item, "level": 9})

    assert counts(await profiles.rewrite(lambda profile: None, on_decode_error=convert)) == (1, 1, 0, 0)
    assert seen == [{"zip": "1"}], "once, with the item as stored"
    assert (await stored(profiles))["p1"] == {"profile_id": "p1", "address": {"postal_code": "1"}, "level": 9}


async def test_an_after_load_hook_that_raises_goes_to_on_error(notes: Repository[Note]) -> None:
    await store(notes, 4)

    def refuse(note: Note, context: dynamoxy.HookContext) -> None:
        if note.note_id == "n2":
            raise LookupError(note.note_id)

    notes.client.hook("after_load", Note)(refuse)
    with pytest.raises(LookupError):
        await notes.rewrite(lambda note: None)
    failures: list[tuple[str, str]] = []
    result = await notes.rewrite(
        raise_level,
        on_error=lambda error, note: failures.append((type(error).__name__, note.note_id)),
        on_decode_error=lambda error, item: None,
    )
    assert counts(result) == (4, 3, 0, 1)
    assert failures == [("LookupError", "n2")]


@pytest.mark.parametrize("error", [LookupError("audit"), dynamoxy.ConditionalCheckFailedError("the audit's own")])
@pytest.mark.parametrize("unique", [False, True])
async def test_an_item_whose_after_save_hook_raises_was_written(
    docs: Repository[Doc], notes: Repository[Note], error: Exception, unique: bool
) -> None:
    await notes.create(Note(note_id="n0"))
    await docs.create(Doc(doc_id="d0", slug="s0"))
    repository: Repository[Any] = docs if unique else notes

    def audit(item: Any, context: dynamoxy.HookContext) -> None:
        raise error

    def add_one(item: Any) -> Any:
        item.level += 1
        return item

    repository.client.hook("after_save")(audit)
    failures: list[Exception] = []
    with testing.capture_events(repository.client, "item.rewrite_failed") as events:
        result = await repository.rewrite(add_one, on_error=lambda error, item: failures.append(error))
    assert counts(result) == (1, 1, 0, 0)
    assert [failure.error if isinstance(failure, dynamoxy.AfterHookError) else failure for failure in failures] == [
        error
    ]
    assert [event.fields["written"] for event in events] == [True]
    (item,) = (await stored(repository)).values() if not unique else [(await stored(docs))["d0"]]
    assert item["level"] == 1, "saved once"
    with pytest.raises(LookupError if isinstance(error, LookupError) else dynamoxy.AfterHookError):
        await repository.rewrite(add_one)


def add_ten(doc: Doc) -> Doc:
    doc.level += 10
    return doc


async def test_an_item_deleted_at_the_last_attempt_is_skipped(docs: Repository[Doc], others: dynamoxy.Client) -> None:
    await docs.create(Doc(doc_id="d1", slug="s1"))
    theirs = others.model(Doc)
    writes = 0

    async def interfere(item: dict[str, Any]) -> None:
        nonlocal writes
        writes += 1
        if writes < 8:
            await theirs.update(Doc.doc_id.eq("d1"), Doc.level.increment(1))
        else:
            await theirs.delete(Doc.doc_id.eq("d1"))

    before_each_write(docs.client, interfere, times=100)
    assert counts(await docs.rewrite(add_ten)) == (1, 0, 1, 0)
    assert writes == 8
    assert await stored(docs) == {}


async def test_items_that_do_not_decode_end_the_rewrite_or_are_reported(notes: Repository[Note]) -> None:
    await store(notes, 3)
    await notes.table.put({"note_id": "bad", "level": "high"})
    with pytest.raises(dynamoxy.ItemDecodeError):
        await notes.rewrite(raise_level, page_size=1)
    keys: list[Any] = []
    with testing.capture_events(notes.client, "item.*") as events:
        result = await notes.rewrite(raise_level, on_decode_error=lambda error, item: keys.append(error.key))
    assert (result.read, result.failed, keys) == (4, 1, [{"note_id": "bad"}])
    assert [event.kind.value for event in events] == ["item.decode_failed"]
    assert (await stored(notes))["bad"] == {"note_id": "bad", "level": "high"}


async def test_a_converted_item_replaces_only_the_item_it_was_converted_from(
    notes: Repository[Note], others: dynamoxy.Client
) -> None:
    levels = {"low": 1, "high": 9}
    for key, level in (("a", "low"), ("b", "high"), ("c", "low")):
        await notes.table.put({"note_id": key, "level": level, "legacy": key})
    table = others.table("rewrite-notes")
    seen: list[tuple[str, str]] = []

    async def convert(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> Note:
        seen.append((item["note_id"], item["level"]))
        if len(seen) == 1:  # another writer, before the converted item is written
            await table.update({"note_id": item["note_id"]}, dynamoxy.F("level").set("high"))
        elif len(seen) == 3:
            await table.delete({"note_id": item["note_id"]})
        item["level"] = levels[item["level"]]
        return notes.from_item(item)

    def refuse(note: Note) -> Note:
        raise AssertionError("the transform is not given converted items")

    with testing.capture_events(notes.client, "item.*") as events:
        result = await notes.rewrite(refuse, on_decode_error=convert)
    assert events == [], "none was left as it was for not decoding"
    assert counts(result) == (3, 2, 1, 0)
    assert seen[1] == (seen[0][0], "high"), "converted again from the item as stored then"
    items = await stored(notes)
    first, deleted = seen[0][0], seen[2][0]
    (other,) = {"a", "b", "c"} - {first, deleted}
    assert set(items) == {first, other}
    assert items[first]["level"] == 9
    assert items[first]["legacy"] == first
    assert isinstance(items[other]["level"], int)


async def test_a_converted_unique_value_moves_its_guard(docs: Repository[Doc]) -> None:
    await docs.create(Doc(doc_id="d1", slug="s1"))
    await docs.table.update({"doc_id": "d1"}, dynamoxy.F("level").set("low"))

    def convert(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> Doc:
        return docs.from_item({**item, "level": 1, "slug": "s2"})

    assert counts(await docs.rewrite(raise_level, on_decode_error=convert)) == (1, 1, 0, 0)
    assert (await stored(docs))["d1"]["slug"] == "s2"
    assert (await docs.verify_unique()).ok


async def test_an_item_that_stops_decoding_while_it_is_rewritten(
    notes: Repository[Note], others: dynamoxy.Client
) -> None:
    async def spoil(item: dict[str, Any]) -> None:
        await others.table("rewrite-notes").update({"note_id": item["note_id"]}, dynamoxy.F("level").set("high"))

    await store(notes, 1)
    before_each_write(notes.client, spoil)
    with pytest.raises(dynamoxy.ItemDecodeError):
        await notes.rewrite(raise_level)
    await notes.put(Note(note_id="n0"))
    before_each_write(notes.client, spoil)
    with testing.capture_events(notes.client, "item.decode_failed") as events:
        result = await notes.rewrite(raise_level, on_decode_error=lambda error, item: None)
    assert counts(result) == (1, 0, 0, 1)
    assert len(events) == 1


async def test_what_an_item_refuses_ends_the_rewrite_or_goes_to_on_error(docs: Repository[Doc]) -> None:
    for number in range(5):
        await docs.create(Doc(doc_id=f"d{number}", slug=f"s{number}"))

    def transform(doc: Doc) -> Doc:
        match doc.doc_id:
            case "d0":
                doc.level = 101  # refused by the field
            case "d1":
                doc.slug = "s4"  # taken
            case "d2":
                raise LookupError("no such plan")
            case _:
                doc.level = 1
        return doc

    with pytest.raises((dynamoxy.ValidationError, dynamoxy.UniqueConstraintError, LookupError)):
        await docs.rewrite(transform)
    failures: dict[str, type] = {}

    async def report(error: Exception, doc: Doc) -> None:
        failures[doc.doc_id] = type(error)

    with testing.capture_events(docs.client, "item.rewrite_failed") as events:
        result = await docs.rewrite(transform, on_error=report)
    assert counts(result) == (5, 2, 0, 3)
    assert failures == {"d0": dynamoxy.ValidationError, "d1": dynamoxy.UniqueConstraintError, "d2": LookupError}
    assert sorted(event.fields["error"] for event in events) == [
        "LookupError",
        "UniqueConstraintError",
        "ValidationError",
    ]
    assert "no such plan" not in repr(events)


async def test_a_result_that_is_not_the_item_is_refused(notes: Repository[Note]) -> None:
    await store(notes, 2)
    other = (await notes.scan().all())[-1]
    results: list[tuple[Any, type[Exception], str]] = [
        ("done", TypeError, "returned a str"),
        (Note(note_id="n9"), TypeError, "returned a new Note"),
        (other, ValueError, "returned another Note"),
    ]
    before = await stored(notes)
    for value, error, message in results:
        with pytest.raises(error, match=message):
            await notes.rewrite(lambda note, value=value: value, on_error=lambda error, note: None)
    with pytest.raises(TypeError, match="returned a new Note"):
        await notes.rewrite(lambda note: note.copy(text="x"))
    assert await stored(notes) == before
    # What a conversion makes is checked too: a new instance would replace the item without its other attributes.
    await notes.table.put({"note_id": "bad", "level": "high", "legacy": 1})
    before = await stored(notes)
    for value, error, message in [*results, (Note(note_id="bad"), TypeError, "returned a new Note")]:
        with pytest.raises(error, match="on_decode_error " + message):
            await notes.rewrite(
                lambda note: None,
                on_decode_error=lambda error, item, value=value: value,  # type: ignore[misc]
                on_error=lambda error, note: None,
            )
    assert await stored(notes) == before


async def test_failures_of_the_service_always_end_the_rewrite() -> None:
    retry = dynamoxy.RetryPolicy(max_attempts=1)
    async with testing.memory_client(tables=[Note], retry=retry) as client:
        notes = client.model(Note)
        await store(notes, 3)
        for fault, error in (
            ({"error": "throttling"}, dynamoxy.ThrottlingError),
            ({"error": "AccessDeniedException"}, dynamoxy.AccessDeniedError),
            ({"refuse_connection": True}, dynamoxy.TransportError),
            ({"lose_response": True}, dynamoxy.WriteOutcomeUnknownError),
        ):
            reports: list[Any] = []
            testing.inject_fault(client, operation="UpdateItem", **fault)  # type: ignore[arg-type]
            if error is dynamoxy.WriteOutcomeUnknownError:  # and the read that would settle it fails
                testing.inject_fault(client, operation="GetItem", error="throttling")
            with pytest.raises(error):
                await notes.rewrite(raise_level, on_error=lambda error, note: reports.append(error))  # noqa: B023
            assert reports == []
        testing.inject_fault(client, operation="UpdateItem", lose_response=True)
        assert (await notes.rewrite(raise_level)).failed == 0, "settled by its write id"
        assert {item["level"] for item in (await stored(notes)).values()} == {1}


# ---- cursors --------------------------------------------------------------------------------


@pytest.mark.parametrize("secret", [None, "s" * 32])
@pytest.mark.parametrize("segments", [1, 3])
async def test_a_run_that_stops_anywhere_continues_without_missing_an_item(
    client_factory: ClientFactory, segments: int, secret: str | None
) -> None:
    client = client_factory(cursor_secret=secret) if secret else client_factory()
    await client.create_tables(Entry)
    entries = client.model(Entry)
    keys = {(f"l{log}", seq) for log in range(5) for seq in range(4)}
    await entries.batch_put([Entry(log=log, seq=seq) for log, seq in keys])

    class CrashError(Exception):
        pass

    handled: list[tuple[str, int]] = []
    cursor: str | None = None
    runs = 0
    while True:
        runs += 1
        budget = 4  # items until the process dies, in the middle of a page

        async def transform(entry: Entry) -> Entry:
            nonlocal budget
            budget -= 1
            if budget < 0:
                raise CrashError
            await asyncio.sleep(0)
            handled.append((entry.log, entry.seq))
            entry.level += 1
            return entry

        def keep(progress: dynamoxy.RewriteResult) -> None:
            nonlocal cursor
            cursor = progress.cursor

        try:
            result = await entries.rewrite(
                transform, segments=segments if cursor is None else None, after=cursor, page_size=2, on_progress=keep
            )
        except CrashError:
            assert runs < 50
            continue
        break
    assert result.cursor is None
    assert set(handled) == keys, "no item was missed"
    levels = {(item["log"], item["seq"]): item["level"] for item in await entries.table.scan().all()}
    assert levels == {key: handled.count(key) for key in keys}
    # Only the pages in progress when a run stopped were handled again.
    assert len(handled) - len(keys) <= (runs - 1) * segments * 2
    if secret and cursor is not None:
        assert "l1" not in cursor


async def test_a_continued_run_does_not_read_finished_segments_again(client: dynamoxy.Client) -> None:
    # A transform that adds something would add it twice to their items.
    await client.create_tables(Entry)
    entries = client.model(Entry)
    logs = [hashlib.sha256(str(n).encode()).hexdigest() for n in range(40)]  # in every segment
    await entries.batch_put([Entry(log=log, seq=1) for log in logs])
    segments = [{entry.log for entry in await entries.scan().segment(n, 4).all()} for n in range(4)]
    assert all(segments)
    cursors: list[str | None] = []
    await entries.rewrite(lambda entry: None, segments=4, on_progress=lambda report: cursors.append(report.cursor))
    assert len(cursors) == 4  # one for each segment that ended
    left: list[set[str]] = []
    for cursor in cursors[:-1]:
        seen: list[str] = []
        await entries.rewrite(lambda entry, seen=seen: seen.append(entry.log), after=cursor)
        assert len(seen) == len(set(seen))
        left.append(set(seen))
    unfinished = [[n for n in range(4) if segments[n] & logs] for logs in left]
    assert [len(numbers) for numbers in unfinished] == [3, 2, 1]
    assert left == [set().union(*(segments[n] for n in numbers)) for numbers in unfinished]


async def test_cancelling_a_rewrite_leaves_a_cursor_that_misses_nothing(notes: Repository[Note]) -> None:
    await store(notes, 6)
    cursors: list[str | None] = []
    waiting = asyncio.Event()
    calls = 0

    async def transform(note: Note) -> Note:
        nonlocal calls
        calls += 1
        if calls == 4:
            waiting.set()
            await asyncio.sleep(3600)
        note.level += 1
        return note

    task = asyncio.create_task(
        notes.rewrite(transform, page_size=2, on_progress=lambda progress: cursors.append(progress.cursor))
    )
    async with asyncio.timeout(30):
        await waiting.wait()
        task.cancel()
        with pytest.raises(asyncio.CancelledError):
            await task
    assert len(cursors) == 1
    await notes.rewrite(transform, after=cursors[-1], page_size=2)
    levels = [item["level"] for item in (await stored(notes)).values()]
    assert sorted(levels) == [1, 1, 1, 1, 1, 2]


async def test_an_error_lets_the_other_segments_finish_their_item(client: dynamoxy.Client) -> None:
    await client.create_tables(Entry)
    entries = client.model(Entry)
    await entries.batch_put([Entry(log=f"l{log}", seq=seq) for log in range(12) for seq in range(3)])
    started: list[Any] = []
    finished: list[Any] = []

    async def transform(entry: Entry) -> None:
        started.append((entry.log, entry.seq))
        await asyncio.sleep(0.005)
        if len(started) > 6:
            raise LookupError
        finished.append((entry.log, entry.seq))

    with pytest.raises(LookupError):
        await entries.rewrite(transform, segments=4)
    assert len(started) <= 10


async def test_cursors_are_checked_before_any_request(notes: Repository[Note], docs: Repository[Doc]) -> None:
    await store(notes, 4)
    cursors: list[str] = []

    def keep(progress: dynamoxy.RewriteResult) -> None:
        if progress.cursor is not None:
            cursors.append(progress.cursor)

    await notes.rewrite(lambda note: None, segments=2, page_size=1, on_progress=keep)
    cursor = cursors[0]
    scan = (await notes.scan().page_size(1).page()).cursor
    assert scan is not None
    forged = dynamoxy.query.cursor_text(b'{"rewrite":"Note","table":"%s","segments":["x"]}' % notes.table_name.encode())
    start = b'{"rewrite":"Note","table":"%s"' % notes.table_name.encode()
    malformed = [
        dynamoxy.query.cursor_text(start + rest)
        for rest in (
            b"}",
            b',"segments":[]}',
            b',"segments":{"0":false}}',
            b',"segments":[1]}',
            b',"segments":[null]}',
            b',"segments":[false],"more":1}',
            b',"segments":[%s]}' % b",".join([b"false"] * 257),
        )
    ]
    refused: list[tuple[Repository[Any], str, int | None]] = [
        (docs, cursor, None),
        (notes, cursor, 3),
        (notes, scan, None),
        (notes, "not a cursor", None),
        (notes, forged, None),
        *((notes, text, None) for text in malformed),
    ]
    with testing.capture_events(notes.client, "operation.*") as events:
        for repository, given, segments in refused:
            with pytest.raises(dynamoxy.InvalidCursorError):
                await repository.rewrite(lambda item: None, after=given, segments=segments)
    assert events == []
    assert (await notes.rewrite(lambda note: None, after=cursor, segments=2)).cursor is None


async def test_a_cursor_of_many_segments_and_long_keys_continues(notes: Repository[Note]) -> None:
    # A page's cursor is refused when it is longer than any key needs; a rewrite's holds one for each segment.
    keys = {f"{hashlib.sha256(str(number).encode()).hexdigest()}{'k' * 900}" for number in range(300)}
    await notes.batch_put([Note(note_id=key) for key in keys])
    cursors: list[str] = []
    begun: list[str] = []
    together, stopped = asyncio.Event(), asyncio.Event()

    async def transform(note: Note) -> Note | None:
        # 80 segments have read their first item before any goes on, and none begins another: on a
        # slow machine some would be done before others began, and the cursor would never be long.
        begun.append(note.note_id)
        if len(begun) == 80:
            together.set()
        await (together if len(begun) <= 80 else stopped).wait()
        return raise_level(note)

    def stop(progress: dynamoxy.RewriteResult) -> None:
        assert progress.cursor is not None
        if len(progress.cursor) > dynamoxy.query.MAX_CURSOR_LENGTH:  # enough segments are at a key of theirs
            cursors.append(progress.cursor)
            stopped.set()  # the other segments finish their item
            raise RuntimeError("the deploy ends the run")

    with pytest.raises(RuntimeError, match="the deploy ends"):
        await notes.rewrite(transform, segments=100, page_size=1, on_progress=stop)
    assert (await notes.rewrite(raise_level, after=cursors[0])).cursor is None
    assert {item["level"] for item in (await stored(notes)).values()} == {1}


async def test_arguments_are_checked(client_factory: ClientFactory, notes: Repository[Note]) -> None:
    wrong: list[dict[str, Any]] = [
        {"segments": 0},
        {"segments": 257},
        {"segments": True},
        {"page_size": 0},
        {"max_read_units": 0},
        {"max_read_units": float("nan")},
    ]
    for arguments in wrong:
        with pytest.raises(ValueError, match=next(iter(arguments))):
            await notes.rewrite(raise_level, **arguments)
    silent = client_factory(consumed_capacity="NONE").model(Note)
    with pytest.raises(ValueError, match="consumed capacity"):
        await silent.rewrite(raise_level, max_read_units=10)


async def test_progress_is_reported_one_call_at_a_time(client: dynamoxy.Client) -> None:
    await client.create_tables(Entry)
    entries = client.model(Entry)
    await entries.batch_put([Entry(log=f"l{log}", seq=seq) for log in range(8) for seq in range(3)])
    running = 0
    reports: list[dynamoxy.RewriteResult] = []

    async def report(progress: dynamoxy.RewriteResult) -> None:
        nonlocal running
        running += 1
        assert running == 1
        await asyncio.sleep(0)
        running -= 1
        reports.append(progress)

    result = await entries.rewrite(raise_level, segments=4, page_size=2, on_progress=report)
    assert reports[-1] == result
    assert [report.read for report in reports] == sorted(report.read for report in reports)
    assert all(report.cursor is not None for report in reports[:-1])
    assert result == dynamoxy.RewriteResult(read=24, written=24, skipped=0, failed=0, cursor=None)
    assert dataclasses.replace(result, read=0) != result


# ---- read capacity --------------------------------------------------------------------------


async def test_the_scan_stays_within_its_read_units_per_second(client: dynamoxy.Client) -> None:
    await client.create_tables(Entry)
    entries = client.model(Entry)
    for log in range(8):
        for seq in range(4):
            await entries.table.put({"log": f"l{log}", "seq": seq, "level": 0, "filler": "x" * 7000})  # one unit each
    spent: list[tuple[float, float]] = []

    async def measure(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        started = time.monotonic()
        response = await call_next(request)
        if request.operation == "Scan":
            spent.append((started, response.output["consumed_capacity"]["capacity_units"]))
        return response

    client.use(measure)
    rate, page = 20.0, 2.0
    result = await entries.rewrite(lambda entry: None, segments=4, page_size=2, max_read_units=rate)
    assert result.read == 32
    begin, total = spent[0][0], sum(units for _, units in spent)
    assert total >= 28
    consumed = 0.0
    for started, units in sorted(spent):
        # A second's worth at once, and the pages in flight when it ran out.
        assert consumed <= rate * (started - begin) + rate + 4 * page + 0.5
        consumed += units
    assert max(units for _, units in spent) <= page + 0.5


@pytest.mark.parametrize("latency", [0, 0.02])
async def test_no_second_takes_more_than_the_limit_and_a_page_when_pages_are_uneven(latency: float) -> None:
    async with testing.memory_client(tables=(Entry,)) as client:
        entries = client.model(Entry)
        segments = 16
        for log in range(60):
            for seq in range(6):
                filler = "x" * (8000 if log % 4 else 10)  # pages of about half a unit, and of 20
                await entries.table.put({"log": f"l{log}", "seq": seq, "level": 0, "filler": filler})
        if latency:
            testing.inject_fault(client, operation="Scan", latency=latency, times=None)
        spent: list[tuple[float, float]] = []

        async def measure(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            response = await call_next(request)
            spent.append((time.monotonic(), response.output["consumed_capacity"]["capacity_units"]))
            return response

        client.use(measure)
        rate = 100.0
        started = time.monotonic()
        result = await entries.rewrite(lambda entry: None, segments=segments, page_size=20, max_read_units=rate)
        elapsed = time.monotonic() - started
        assert result.read == 360
        largest, total = max(units for _, units in spent), sum(units for _, units in spent)
        assert largest > 10 * min(units for _, units in spent)
        assert total > 2 * rate
        worst = max(sum(units for at, units in spent if begin <= at < begin + 0.99) for begin, _ in spent)
        assert worst <= rate + largest
        assert elapsed >= (total - rate - largest) / rate


async def test_a_high_limit_lets_segments_read_at_once() -> None:
    async with testing.memory_client(tables=(Entry,)) as client:
        entries = client.model(Entry)
        for log in range(40):
            await entries.create(Entry(log=f"l{log}", seq=0))
        testing.inject_fault(client, operation="Scan", latency=0.02, times=None)
        active = most = 0

        async def measure(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            nonlocal active, most
            active += 1
            most = max(most, active)
            try:
                return await call_next(request)
            finally:
                active -= 1

        client.use(measure)
        await entries.rewrite(lambda entry: None, segments=8, max_read_units=2000)
        assert most == 8
        assert (await entries.rewrite(lambda entry: None, segments=8, max_read_units=float("inf"))).read == 40


@pytest.mark.parametrize("told_by", ["version", "updated_at"])
async def test_a_rewrite_of_many_attributes_sees_a_write_that_kept_the_write_id(
    client: dynamoxy.Client, told_by: str
) -> None:
    """A transaction or batch write of dynamoxy before 0.9: the version or the time tells, however much changes."""
    names = [f"f{number}" for number in range(120)]  # more than a condition compares
    space: dict[str, Any] = {
        "__module__": __name__,
        "__annotations__": {"doc_id": Attr[str], **dict.fromkeys(names, Attr[int])},
        "doc_id": partition_key(),
        **{name: field(default=0) for name in names},
    }
    space["__annotations__"][told_by] = Attr[str] if told_by == "version" else Attr[datetime]
    space[told_by] = version() if told_by == "version" else updated_at()
    wide: Any = type(Model)("Wide", (Model,), space, table=f"wide-{told_by.replace('_', '-')}")
    await client.create_tables(wide)
    documents = client.model(wide)
    await documents.create(wide(doc_id="d1"))
    given: list[int] = []

    async def count(document: Any) -> Any:
        given.append(document.f119)
        if len(given) == 1:
            other = "0123456789abcdef" if told_by == "version" else "2020-01-01T00:00:00.000000Z"
            await documents.table.update({"doc_id": "d1"}, F("f119").set(7), F(told_by).set(other))
        for name in names:
            setattr(document, name, getattr(document, name) + 1)
        return document

    assert (await documents.rewrite(count)).written == 1
    assert given == [0, 7]
    stored = await documents.get_or_raise({"doc_id": "d1"}, consistent=True)
    assert (stored.f0, stored.f119) == (1, 8)


async def test_a_conflict_with_a_transaction_is_tried_again_on_the_same_item() -> None:
    """Nothing changed the item, but the write was canceled as another transaction had it."""
    retry = dynamoxy.RetryPolicy(base_delay=0, max_delay=0)
    async with testing.memory_client(tables=(Note, Doc), retry=retry) as client:
        docs, notes = client.model(Doc), client.model(Note)
        await docs.create(Doc(doc_id="d1", slug="a"))
        await store(notes, 1)
        calls = 0

        def rename(doc: Doc) -> Doc:
            nonlocal calls
            calls += 1
            doc.slug = "b"  # moves its guard item, in a transaction
            return doc

        fault = testing.inject_fault(client, operation="TransactWriteItems", error="conflict", times=4)
        assert counts(await docs.rewrite(rename)) == (1, 1, 0, 0)
        assert (fault.triggered, calls) == (4, 2)
        assert (await stored(docs))["d1"]["slug"] == "b"
        fault = testing.inject_fault(client, operation="UpdateItem", error="conflict", times=4)
        assert counts(await notes.rewrite(raise_level)) == (1, 1, 0, 0)
        assert fault.triggered == 4
        testing.inject_fault(client, operation="UpdateItem", error="conflict", times=None)
        with pytest.raises(dynamoxy.TransactionConflictError) as caught:
            await notes.rewrite(lambda note: note.__replace__(text="more"))
        assert "each of 8 attempts" in caught.value.__notes__[0]


async def test_a_unique_value_that_is_taken_is_no_conflict(docs: Repository[Doc]) -> None:
    await docs.create(Doc(doc_id="d1", slug="a"))
    await docs.create(Doc(doc_id="d2", slug="b"))
    calls: list[str] = []

    def take(doc: Doc) -> Doc | None:
        calls.append(doc.doc_id)
        doc.slug = "a"
        return doc if doc.doc_id == "d2" else None

    with pytest.raises(dynamoxy.UniqueConstraintError):
        await docs.rewrite(take)
    assert calls.count("d2") == 1, "trying again would find it taken again"


async def test_an_overridden_save_that_deletes_the_item_leaves_nothing_to_read(client: dynamoxy.Client) -> None:
    class Expiring(Repository[Note]):
        async def save(self, item: Note, *, condition: dynamoxy.Condition | None = None) -> Note:
            if item.text != "expired":
                return await super().save(item, condition=condition)
            await self.table.delete({"note_id": item.note_id})
            return item

    await client.create_tables(Note)
    notes = Expiring(client)
    await store(notes, 2)

    def expire(note: Note) -> Note:
        note.text = "expired" if note.note_id == "n0" else "kept"
        return note

    result = await notes.rewrite(expire)
    assert (result.read, result.failed) == (2, 0)
    assert {name: item["text"] for name, item in (await stored(notes)).items()} == {"n1": "kept"}
