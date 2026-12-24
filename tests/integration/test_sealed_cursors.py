"""Sealed cursors: ``Client(cursor_secret=...)`` encrypts and authenticates ``page.cursor``."""

from __future__ import annotations

import base64
import json
import uuid
from decimal import Decimal
from typing import Any

import pytest

import dynamoxy
from dynamoxy import Attr, GlobalIndex, Model, partition_key, sort_key
from dynamoxy.query import Query, encode_cursor
from tests.conftest import ClientFactory

SECRET = "s" * 32
OTHER_SECRET = "o" * 32


class Message(Model, table="sealed-cursors", entity="Message"):
    mailbox: Attr[str] = partition_key()
    seq: Attr[int] = sort_key()
    sender: Attr[str]

    by_sender = GlobalIndex(partition_key="sender", sort_key="seq")


def _sibling(client_factory: ClientFactory, client: dynamoxy.Client, **options: object) -> dynamoxy.Client:
    """Another client of the same tables."""
    if client.store is not None:
        options["store"] = client.store
    return client_factory(**options)


async def _messages(client: dynamoxy.Client) -> dynamoxy.Repository[Message]:
    await client.create_tables(Message)
    messages = client.model(Message)
    await messages.batch_put(
        [
            Message(mailbox=mailbox, seq=seq, sender="ada@example.com")
            for mailbox in ("ada@example.com", "bo@example.com")
            for seq in range(5)
        ]
    )
    return messages


async def test_sealed_cursors_hide_keys_and_continue_their_query(client_factory: ClientFactory) -> None:
    client = client_factory(cursor_secret=SECRET)
    messages = await _messages(client)
    query = messages.query(Message.mailbox.eq("ada@example.com")).page_size(2)
    page = await query.page()
    assert page.cursor is not None
    assert page.last_evaluated_key == {"mailbox": "ada@example.com", "seq": 1}
    decoded = base64.urlsafe_b64decode(page.cursor + "=" * (-len(page.cursor) % 4))
    assert b"ada@example.com" not in decoded, "a sealed cursor does not show the key values"
    assert page.cursor != encode_cursor(page.last_evaluated_key)
    # The same key sealed twice gives another cursor (a random nonce): both continue.
    again = await query.page()
    assert again.cursor != page.cursor
    assert [message.seq for message in await query.after(page.cursor).page()] == [2, 3]
    assert [message.seq for message in await query.after(again.cursor).page()] == [2, 3]
    seen: list[int] = []
    cursor = None
    while True:
        current = await (query.after(cursor) if cursor else query).page()
        seen += [message.seq for message in current]
        cursor = current.cursor
        if cursor is None:
            break
    assert seen == list(range(5))


async def test_sealed_cursors_are_bound_to_table_index_and_partition(client_factory: ClientFactory) -> None:
    client = client_factory(cursor_secret=SECRET)
    messages = await _messages(client)
    page = await messages.query(Message.mailbox.eq("ada@example.com")).page_size(1).page()
    by_sender = await messages.query(Message.sender.eq("ada@example.com"), index=Message.by_sender).page_size(1).page()
    scanned = await messages.scan().page_size(1).page()
    assert page.cursor is not None
    assert by_sender.cursor is not None
    assert scanned.cursor is not None
    with dynamoxy.collect() as collected:
        for query, cursor in [
            (messages.query(Message.mailbox.eq("bo@example.com")), page.cursor),  # another partition
            (
                messages.query(Message.sender.eq("ada@example.com"), index=Message.by_sender),
                page.cursor,
            ),  # another index
            (messages.query(Message.mailbox.eq("ada@example.com")), by_sender.cursor),
            (messages.query(Message.mailbox.eq("ada@example.com")), scanned.cursor),  # a scan's
            (messages.scan(), page.cursor),
            (messages.table.query(dynamoxy.F("mailbox") == "bo@example.com"), page.cursor),
        ]:
            with pytest.raises(dynamoxy.InvalidCursorError, match="not a cursor this query returned") as caught:
                query.after(cursor)
            assert [(error.path, error.value) for error in caught.value.errors] == [("cursor", None)]
    assert collected.calls == 0
    # The dict-level query of the same table and partition is the same read.
    raw = messages.table.query(dynamoxy.F("mailbox") == "ada@example.com")
    assert [item["seq"] for item in await raw.after(page.cursor).page_size(1).page()] == [1]
    assert len(await messages.scan().after(scanned.cursor).all()) == 9


async def test_sealed_cursors_refuse_unsealed_changed_and_foreign_cursors(client_factory: ClientFactory) -> None:
    client = client_factory(cursor_secret=SECRET)
    messages = await _messages(client)
    query = messages.query(Message.mailbox.eq("ada@example.com"))
    page = await query.page_size(1).page()
    assert page.cursor is not None
    other = _sibling(client_factory, client, cursor_secret=OTHER_SECRET)
    foreign = await other.model(Message).query(Message.mailbox.eq("ada@example.com")).page_size(1).page()
    assert foreign.cursor is not None
    unsealed = encode_cursor({"mailbox": "ada@example.com", "seq": 3})
    assert unsealed is not None
    changed = page.cursor[:-3] + ("A" if page.cursor[-3] != "A" else "B") + page.cursor[-2:]
    for cursor in [unsealed, foreign.cursor, changed, page.cursor[:-4], "", "AAAA"]:
        with pytest.raises(dynamoxy.InvalidCursorError):
            query.after(cursor)
    with pytest.raises(dynamoxy.InvalidCursorError, match="not URL-safe base64"):
        query.after(page.cursor + "!")
    # A raw LastEvaluatedKey comes from trusted code, not from clients: it is not sealed.
    assert [message.seq for message in await query.after(page.last_evaluated_key).page_size(1).page()] == [1]


async def test_rotated_secrets_open_cursors_of_the_old_one(client_factory: ClientFactory) -> None:
    old = client_factory(cursor_secret=OTHER_SECRET)
    page = await (await _messages(old)).query(Message.mailbox.eq("ada@example.com")).page_size(1).page()
    assert page.cursor is not None
    rotated = _sibling(client_factory, old, cursor_secret=[SECRET, OTHER_SECRET.encode()])
    query = rotated.model(Message).query(Message.mailbox.eq("ada@example.com")).page_size(1)
    assert [message.seq for message in await query.after(page.cursor).page()] == [1]
    fresh = await query.page()
    assert fresh.cursor is not None
    # New cursors are sealed with the first secret: the old one alone does not open them.
    with pytest.raises(dynamoxy.InvalidCursorError):
        old.model(Message).query(Message.mailbox.eq("ada@example.com")).after(fresh.cursor)
    current = _sibling(client_factory, old, cursor_secret=SECRET)
    assert [
        message.seq
        for message in await current.model(Message)
        .query(Message.mailbox.eq("ada@example.com"))
        .after(fresh.cursor)
        .page_size(1)
        .page()
    ] == [1]


async def test_unsealed_cursors_must_hold_the_key_attributes_of_the_read(client_factory: ClientFactory) -> None:
    client = client_factory()
    messages = await _messages(client)
    for key in (
        {"mailbox": "ada@example.com"},
        {"mailbox": "ada@example.com", "seq": 1, "sender": "ada@example.com"},
        {"mailbox": "ada@example.com", "other": 1},
    ):
        cursor = encode_cursor(key)
        assert cursor is not None
        query = messages.query(Message.mailbox.eq("ada@example.com")).after(cursor)
        with dynamoxy.collect() as collected:
            for read in (query.page(), query.all(), query.count()):
                with pytest.raises(dynamoxy.InvalidCursorError, match="key attributes"):
                    await read
        assert collected.calls == 0
    index_cursor = encode_cursor({"mailbox": "ada@example.com", "seq": 1, "sender": "ada@example.com"})
    assert index_cursor is not None
    by_sender = messages.query(Message.sender.eq("ada@example.com"), index=Message.by_sender)
    assert [message.seq for message in await by_sender.after(index_cursor).all()][-1] == 4
    # Dict-level reads leave it to DynamoDB: their key names would take a DescribeTable request,
    # which a role allowed to read the table may not be allowed.
    raw = messages.table.query(dynamoxy.F("mailbox") == "ada@example.com")
    with dynamoxy.collect() as collected, pytest.raises(dynamoxy.ValidationError):
        await raw.after(encode_cursor({"mailbox": "ada@example.com"})).page()
    assert [record.operation for record in collected.records] == ["Query"]


@pytest.mark.parametrize(
    ("secret", "error", "match"),
    [
        ("short", ValueError, "cursor_secret 0 has 5 bytes"),
        (b"x" * 31, ValueError, "at least 32 bytes"),
        ([], ValueError, "at least one secret"),
        (["x" * 32, 5], TypeError, "got int at 1"),
    ],
)
def test_cursor_secrets_are_checked(secret: object, error: type[Exception], match: str) -> None:
    with pytest.raises(error, match=match) as caught:
        dynamoxy.Client(cursor_secret=secret)  # type: ignore[arg-type]
    assert "short" not in str(caught.value), "the secret stays out of messages"


def test_clients_do_not_show_their_cursor_secret() -> None:
    secret = uuid.uuid4().hex * 2
    client = dynamoxy.Client(cursor_secret=secret)
    assert secret not in repr(client)
    assert all(secret not in repr(value) for value in vars(client).values())


@pytest.mark.parametrize("secret", [None, SECRET], ids=["unsealed", "sealed"])
async def test_a_scan_cursor_continues_only_its_segment(
    client_factory: ClientFactory, backend: str, secret: str | None
) -> None:
    # DynamoDB's Scan must be given a segment's ExclusiveStartKey with that segment: a cursor of
    # another segment is refused before the request, sealed (bound to the segment) or not
    # (it records its segment).
    client = client_factory(cursor_secret=secret) if secret else client_factory()
    messages = await _messages(client)
    scan = messages.scan().page_size(1)
    first = await scan.segment(0, 2).page()
    if first.cursor is None:
        pytest.skip("segment 0 of 2 holds at most one item")  # pragma: no cover
    cursor = first.cursor
    # Its own segment continues.
    rest = await scan.segment(0, 2).after(cursor).all()
    assert len(rest) + len(first.items) == len(await scan.segment(0, 2).all())
    for other in (scan.segment(1, 2), scan.segment(0, 4), scan):
        with dynamoxy.collect() as collected, pytest.raises(dynamoxy.InvalidCursorError, match="segment"):
            await other.after(cursor).page()
        assert collected.records == [], "refused before any request"
    # segment() after after() checks the cursor against the segment it now reads.
    with pytest.raises(dynamoxy.InvalidCursorError, match="segment"):
        scan.segment(0, 2).after(cursor).segment(1, 2)
    with pytest.raises(dynamoxy.InvalidCursorError):
        messages.query(Message.mailbox.eq("ada@example.com")).after(cursor)
    # A cursor of a whole scan carries no segment: a segment read cannot tell it apart from one
    # of its own. DynamoDB takes it for the segment that holds its key and refuses it for the other
    # (measured in eu-north-1 on 2026-12-23, round 5); MiniStack takes it for both.
    whole = await scan.page()
    assert whole.cursor is not None
    if secret is None:
        refused = 0
        for segment in (0, 1):
            for continued in (
                scan.segment(segment, 2).after(whole.cursor),
                scan.after(whole.cursor).segment(segment, 2),
            ):
                try:
                    await continued.page()
                except dynamoxy.ValidationError as error:
                    refused += "ExclusiveStartKey with correct Segment" in str(error)
        assert refused == (2 if backend == "memory" else 0)
    else:
        with pytest.raises(dynamoxy.InvalidCursorError):
            await scan.segment(1, 2).after(whole.cursor).page()
        with pytest.raises(dynamoxy.InvalidCursorError):
            scan.after(whole.cursor).segment(1, 2)


def test_unsealed_segment_cursors_record_their_segment() -> None:
    from dynamoxy.query import _decode_cursor, _encode_segment_cursor, decode_cursor

    cursor = _encode_segment_cursor({"pk": "a"}, (1, 3))
    assert cursor is not None
    assert _decode_cursor(cursor) == ({"pk": "a"}, (1, 3))
    assert decode_cursor(cursor) == {"pk": "a"}
    assert _decode_cursor(encode_cursor({"pk": "a"}) or "") == ({"pk": "a"}, None)
    for segment in ([3, 3], [-1, 2], [0], [0, 2_000_000], [True, 2], ["0", 2]):
        text = base64.urlsafe_b64encode(json.dumps({"key": {"pk": {"S": "a"}}, "segment": segment}).encode()).decode()
        with pytest.raises(dynamoxy.InvalidCursorError, match="segment"):
            _decode_cursor(text)


class Member(Model, table="cursor-listings", entity="Member"):
    pk: Attr[str] = partition_key(template="TENANT#{tenant_id}")
    sk: Attr[str] = sort_key(template="MEMBER#{member_id}")
    tenant_id: Attr[str]
    member_id: Attr[str]


class Project(Model, table="cursor-listings", entity="Project"):
    pk: Attr[str] = partition_key(template="TENANT#{tenant_id}")
    sk: Attr[str] = sort_key(template="PROJECT#{project_id}")
    tenant_id: Attr[str]
    project_id: Attr[str]


@pytest.mark.parametrize("secret", [None, SECRET])
async def test_a_cursor_of_another_query_of_the_partition_is_refused(
    client_factory: ClientFactory, secret: str | None
) -> None:
    client = client_factory(cursor_secret=secret)
    await client.create_tables(Member)
    members, projects = client.model(Member), client.model(Project)
    await members.batch_put([Member(tenant_id="t1", member_id=f"m{n}") for n in range(3)])
    await projects.batch_put([Project(tenant_id="t1", project_id=f"p{n}") for n in range(3)])
    page = await members.query(Member.tenant_id.eq("t1")).page_size(1).page()
    assert page.cursor is not None
    with dynamoxy.collect() as collected:
        with pytest.raises(dynamoxy.InvalidCursorError, match="another query returned it"):
            await projects.query(Project.tenant_id.eq("t1")).after(page.cursor).page()
        with pytest.raises(dynamoxy.InvalidCursorError, match="another query returned it"):
            await members.query(Member.tenant_id.eq("t1")).where(Member.sk > "MEMBER#m1").after(page.cursor).all()
    assert collected.calls == 0
    # The query that returned it continues.
    rest = await members.query(Member.tenant_id.eq("t1")).after(page.cursor).all()
    assert [member.member_id for member in rest] == ["m1", "m2"]


class NumberBox(Model, table="sealed-numbers"):
    box: Attr[Decimal] = partition_key()
    seq: Attr[int] = sort_key()


class DigestBox(Model, table="sealed-digests"):
    box: Attr[bytes] = partition_key()
    seq: Attr[int] = sort_key()


@pytest.mark.parametrize(
    ("model", "box", "same", "other"),
    [
        (NumberBox, Decimal("1.5"), Decimal("1.50"), Decimal("-1.5")),
        (NumberBox, Decimal(100), Decimal("1E+2"), Decimal(1000)),
        (DigestBox, b"\x00\xff", b"\x00\xff", b"\x00"),
    ],
)
async def test_sealed_cursors_are_bound_to_number_and_binary_partitions(
    client_factory: ClientFactory, model: type[Any], box: object, same: object, other: object
) -> None:
    client = client_factory(cursor_secret=SECRET)
    await client.create_tables(model)
    boxes = client.model(model)
    await boxes.batch_put([model(box=value, seq=seq) for value in (box, other) for seq in range(3)])
    page = await boxes.query(model.box.eq(box)).page_size(2).page()
    assert page.cursor is not None
    # However the value of the partition is written, it is the same partition.
    rest = await boxes.query(model.box.eq(same)).after(page.cursor).all()
    assert [item.seq for item in rest] == [2]
    with pytest.raises(dynamoxy.InvalidCursorError):
        boxes.query(model.box.eq(other)).after(page.cursor)


@pytest.mark.parametrize("secret", [None, SECRET])
async def test_only_pages_that_are_returned_get_a_cursor(
    client_factory: ClientFactory, monkeypatch: pytest.MonkeyPatch, secret: str | None
) -> None:
    client = client_factory(cursor_secret=secret)
    messages = await _messages(client)
    made: list[object] = []
    encode = Query._encode_cursor

    def counted(query: Query[Any], key: dict[str, Any] | None) -> str | None:
        made.append(key)
        return encode(query, key)

    monkeypatch.setattr(Query, "_encode_cursor", counted)
    query = messages.query(Message.mailbox.eq("ada@example.com")).page_size(2)
    # Readers of the items only: a cursor takes a tenth of a small read, and more when it is sealed.
    assert [message.seq for message in await query.all()] == [0, 1, 2, 3, 4]
    assert [message.seq async for message in query] == [0, 1, 2, 3, 4]
    assert [message.seq for message in await query.limit(3).all()] == [0, 1, 2]
    first = await query.first()
    assert first is not None
    assert first.seq == 0
    assert made == []
    # Pages go on from their cursors, also from one cut at a limit.
    pages = [page async for page in query.limit(3).pages()]
    assert [[message.seq for message in page.items] for page in pages] == [[0, 1], [2]]
    for page, rest in zip(pages, ([2, 3, 4], [3, 4]), strict=True):
        assert page.cursor is not None
        assert [message.seq for message in await query.after(page.cursor).all()] == rest
    page = await query.page()
    assert page.cursor is not None
    assert len(made) == 3
