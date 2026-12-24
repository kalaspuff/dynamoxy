"""Values and stored items made to get past validation, or to raise what no caller expects.

Each once raised something else than dynamoxy's own error, or quoted the value it refused.
"""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator, Mapping
from decimal import Decimal
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, Document, Model, field, partition_key, sort_key, testing
from dynamoxy._core import item_size
from dynamoxy.codecs import JsonCodec


# How deep json goes depends on the Python version and the stack's size: these give up at 1,000 levels everywhere.
def dumps(value: Any) -> str:
    inner = value
    for _ in range(1_000):
        if not isinstance(inner, list):
            return json.dumps(value)
        inner = inner[0]
    raise RecursionError("maximum recursion depth exceeded")


def loads(text: str) -> Any:
    if text.startswith("[" * 1_000):
        raise RecursionError("maximum recursion depth exceeded")
    return json.loads(text)


class Tag(Document):
    label: Attr[str]
    color: Attr[str] = field(default="red")


class Note(Model, table="hostile-notes"):
    note_id: Attr[str] = partition_key()
    sk: Attr[str] = sort_key(default="NOTE")
    data: Attr[dynamoxy.JsonValue] = field(default=None)
    items: Attr[list[dynamoxy.JsonValue]] = field(default_factory=list)
    text: Attr[Any] = field(default=None, codec=JsonCodec(dumps=dumps, loads=loads))
    anything: Attr[Any] = field(default=None)
    amount: Attr[Decimal] = field(default=Decimal(1))
    tag: Attr[Tag | None] = field(default=None)


@pytest.fixture
def notes() -> dynamoxy.Repository[Note]:
    return testing.memory_client(tables=[Note]).model(Note)


def nested(depth: int) -> Any:
    value: Any = 1
    for _ in range(depth):
        value = [value]
    return value


NAN = Decimal("NaN918273645")
REFUSED: list[tuple[str, Any, str]] = [
    ("data", nested(5_000), "nested too deeply"),
    ("items", [nested(5_000)], "nested too deeply"),
    ("text", nested(5_000), "nested too deeply"),
    ("amount", NAN, "cannot store NaN"),
    ("amount", "sNaN918273645", "cannot store NaN"),
    ("tag", {"label": "x", "a@b": 1}, "'a@b' is not a field of Tag"),
    ("tag", {"self": "x"}, "self is not a field of Tag"),
    ("tag", {"label": "x", 7: 1}, "<int> is not a field of Tag"),
]


@pytest.mark.parametrize(("name", "value", "message"), REFUSED)
async def test_refused_values_are_validation_errors_that_do_not_quote_them(
    notes: dynamoxy.Repository[Note], name: str, value: Any, message: str
) -> None:
    await notes.put(Note(note_id="1"))
    path = getattr(Note, name)
    key = Note.key(Note.note_id.eq("1"), Note.sk.eq("NOTE"))

    async def construct() -> None:
        Note(note_id="1", **{name: value})

    ways: list[Callable[[], Any]] = [
        construct,
        lambda: notes.update(key, path.set(value)),
        lambda: notes.scan().filter(path == value).all(),
        lambda: notes.patch(key, {name: value}, fields=dynamoxy.ALL_FIELDS),
    ]
    for way in ways:
        with pytest.raises(dynamoxy.ValidationError, match=message) as refused:
            await way()
        assert "918273645" not in str(refused.value)


async def test_a_signaling_nan_is_refused_wherever_it_is(notes: dynamoxy.Repository[Note]) -> None:
    key = Note.key(Note.note_id.eq("1"), Note.sk.eq("NOTE"))
    for value in (Decimal("sNaN12"), {"n": [Decimal("sNaN12")]}):
        with pytest.raises(dynamoxy.ValidationError, match=r"NaN or infinite, got Decimal\(sNaN\)"):
            await notes.update(key, Note.anything.set(value))


async def test_json_text_nested_too_deeply_is_an_item_that_does_not_decode(client: dynamoxy.Client) -> None:
    await client.create_tables(Note)
    notes = client.model(Note)
    await notes.put(Note(note_id="good", text=[1]))
    deep = "[" * 5_000 + "]" * 5_000
    await client.table("hostile-notes").put({"note_id": "deep", "sk": "NOTE", "text": deep})
    with pytest.raises(dynamoxy.ItemDecodeError, match="text"):
        await notes.get(Note.note_id.eq("deep"), Note.sk.eq("NOTE"))
    broken: list[object] = []
    read = await notes.scan().on_decode_error(lambda error, item: broken.append(error.key)).all()
    assert [note.note_id for note in read] == ["good"]
    assert broken == [{"note_id": "deep", "sk": "NOTE"}]


async def test_lone_surrogates_in_keys_and_tokens(client: dynamoxy.Client) -> None:
    await client.create_tables(Note)
    notes = client.model(Note)
    for number in range(2):
        await notes.put(Note(note_id="1", sk=str(number)))
    cursor = (await notes.query(Note.note_id.eq("1")).limit(1).page()).cursor
    assert cursor is not None
    with pytest.raises(dynamoxy.InvalidCursorError):
        notes.query(Note.note_id.eq("1\ud800")).after(cursor)
    sealed = testing.memory_client(tables=[Note], cursor_secret="s" * 32).model(Note)
    with pytest.raises(dynamoxy.InvalidCursorError):
        sealed.query(Note.note_id.eq("1\ud800")).after(cursor)
    for token in ("t\ud800", "\udfff" * 36):
        with pytest.raises(ValueError, match="lone surrogate") as refused:
            client.transaction(token=token)
        assert type(refused.value) is ValueError
    with pytest.raises(TypeError, match="token is a str, got int"):
        client.transaction(token=7)  # type: ignore[arg-type]  # ty: ignore[invalid-argument-type]


def test_a_list_or_map_in_a_key_holds_no_separator() -> None:
    class Entry(Model, table="hostile-entries"):
        pk: Attr[str] = partition_key(template="ENTRY#{kind}#{value}")
        kind: Attr[str]
        value: Attr[Any]

    Entry(kind="a", value=[1, "b"])
    for value in (["b#c"], {"b": "#"}, {"b#": 1}, {"x#y"}):
        with pytest.raises(dynamoxy.ValidationError, match="must not contain '#'"):
            Entry(kind="a", value=value)
    with pytest.raises(dynamoxy.ValidationError, match="nested too deeply"):
        Entry(kind="a", value=nested(200_000))


async def test_a_list_nested_too_deeply_for_a_key_is_refused_where_separators_are_allowed() -> None:
    class Entry(Model, table="hostile-allowed"):
        pk: Attr[str] = partition_key(template=dynamoxy.KeyTemplate("ENTRY#{value}", allow_separators=["value"]))
        value: Attr[Any]

    entries = testing.memory_client(tables=[Entry]).model(Entry)
    with pytest.raises(dynamoxy.ValidationError, match="nested too deeply"):
        await entries.put(Entry(value=nested(200_000)))


class Changing(Mapping[str, Any]):
    """A mapping that changes the dict it is in as it is read, as another thread may."""

    def __init__(self, change: Callable[[], object]) -> None:
        self.change = change

    def __getitem__(self, name: str) -> Any:
        return 1

    def __iter__(self) -> Iterator[str]:
        self.change()
        return iter(["a"])

    def __len__(self) -> int:
        return 1


@pytest.mark.parametrize("change", ["added", "removed", "moved", "replaced"])
@pytest.mark.parametrize("size", range(1, 12))  # Python packs a dict's members together at some sizes
async def test_a_dict_that_changes_while_it_is_converted_is_taken_as_it_was(change: str, size: int) -> None:
    def item() -> dict[str, Any]:
        found: dict[str, Any] = {"note_id": "1", "sk": "1"}

        def changed() -> None:
            if change in ("removed", "replaced"):
                del found["n0"]
            if change in ("added", "replaced"):
                found["new"] = 1
            if change == "moved":
                for name in ("note_id", "n0"):
                    found[name] = found.pop(name)

        found.update({"m": Changing(changed), **{f"n{number}": 1 for number in range(size)}})
        return found

    names = {"note_id", "sk", "m", *(f"n{number}" for number in range(size))}
    assert dynamoxy.to_wire(item()).keys() == names
    assert dynamoxy.to_wire({"nested": [item()]})["nested"]["L"][0]["M"].keys() == names
    assert item_size(item()) == item_size(dict.fromkeys(names, 1) | {"note_id": "1", "sk": "1", "m": {"a": 1}})
    table = testing.memory_client(tables=[Note]).table("hostile-notes")
    await table.put({"note_id": "1", "sk": "1", "nested": item()})
    stored = await table.get({"note_id": "1", "sk": "1"})
    assert stored is not None
    assert stored["nested"].keys() == names
