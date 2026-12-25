"""What a batch writer does around its requests: hooks, duplicates, cancelled flushes, errors of hooks."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Iterator
from datetime import UTC, datetime
from typing import Annotated, Any

import pytest
from pydantic import Field

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, sort_key, testing
from tests.models import Event, User

CALLS: list[tuple[str, str]] = []


class Job(Model, table="batch-writer-jobs"):
    """Records its hooks; the after_* hooks of jobs named ``fails-...`` raise."""

    job_id: Attr[str] = partition_key()
    state: Attr[str] = field(default="new", max_length=10)

    def _called(self, hook: str) -> None:
        CALLS.append((hook, self.job_id))
        if hook.startswith("after") and self.job_id.startswith("fails"):
            raise RuntimeError(f"{hook} of {self.job_id}")

    @dynamoxy.before_save
    def on_before_save(self) -> None:
        self._called("before_save")

    @dynamoxy.after_save
    def on_after_save(self) -> None:
        self._called("after_save")

    @dynamoxy.before_delete
    def on_before_delete(self) -> None:
        self._called("before_delete")

    @dynamoxy.after_delete
    def on_after_delete(self) -> None:
        self._called("after_delete")


@pytest.fixture(autouse=True)
def calls() -> Iterator[list[tuple[str, str]]]:
    CALLS.clear()
    yield CALLS
    CALLS.clear()


@pytest.fixture
async def jobs(client: dynamoxy.Client) -> dynamoxy.Repository[Job]:
    await client.create_tables(Job, Event)
    return client.model(Job)


async def stored_ids(jobs: dynamoxy.Repository[Job]) -> list[str]:
    return sorted(job.job_id for job in await jobs.scan(consistent=True).all())


async def test_deletes_of_instances_run_their_hooks_and_unload_them(
    jobs: dynamoxy.Repository[Job], calls: list[tuple[str, str]]
) -> None:
    job = await jobs.create(Job(job_id="j1"))
    operations: list[str] = []

    @jobs.client.hook("after_delete", Job)
    def record(job: Job, context: dynamoxy.HookContext) -> None:
        operations.append(context.operation)

    calls.clear()
    async with jobs.client.batch_writer() as batch:
        await batch.delete(job)
        assert calls == [("before_delete", "j1")], "as delete() is called: the instance may be another item's later"
    assert calls == [("before_delete", "j1"), ("after_delete", "j1")]
    assert operations == ["batch_delete"]
    assert not job.is_loaded
    assert await stored_ids(jobs) == []


async def test_raw_items_are_deduplicated_only_by_a_key_given(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    async with client.batch_writer() as batch:
        for kind in ("first", "last"):
            await batch.put_item("events", {"stream": "s", "seq": 1, "kind": kind}, key={"stream": "s", "seq": 1})
        await batch.put_item("events", {"stream": "s", "seq": 2, "kind": "a"})
        await batch.put_item("events", {"stream": "s", "seq": 3, "kind": "a"})
        assert len(batch) == 3
        await batch.put_item("events", {"stream": "s", "seq": 4, "kind": "a"}, key={"stream": "s", "seq": 4})
        await batch.delete_item("events", {"seq": 4, "stream": "s"})
    items = await client.table("events").scan(consistent=True).all()
    assert sorted((item["seq"], item["kind"]) for item in items) == [(1, "last"), (2, "a"), (3, "a")]


async def test_a_flush_refuses_raw_items_of_one_key_queued_without_it(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    batch = client.batch_writer()
    for number in range(30):
        await batch.put_item("events", {"stream": "s", "seq": number, "kind": "first"})
    await batch.put_item("events", {"stream": "s", "seq": 3, "kind": "last"})
    with pytest.raises(dynamoxy.ValidationError, match="write 30 of the flush has the same key as write 3 "):
        await batch.flush()
    assert await client.table("events").scan(consistent=True).all() == [], "nothing was sent"
    assert len(batch) == 30, "the others are still queued"
    await batch.flush()
    items = await client.table("events").scan(consistent=True).all()
    assert sorted((item["seq"], item["kind"]) for item in items) == [(number, "first") for number in range(30)]


async def test_a_missing_table_does_not_keep_a_flush_from_writing_the_other_tables(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    batch = client.batch_writer()
    await batch.put_item("missing", {"pk": "a"})
    for number in range(30):
        await batch.put_item("events", {"stream": "s", "seq": number, "kind": "a"})
    with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
        await batch.flush()
    assert isinstance(caught.value.error, dynamoxy.ResourceNotFoundError)
    assert ("put", {"pk": "a"}) in caught.value.unprocessed
    assert len(batch) == 0, "what a flush reports is no longer queued"
    for number in range(30):
        await batch.put_item("events", {"stream": "s", "seq": number, "kind": "a"})
    await batch.flush()
    assert len(await client.table("events").scan(consistent=True).all()) == 30


async def test_models_with_unique_attributes_and_flush_sizes_below_one_are_refused(client: dynamoxy.Client) -> None:
    await client.create_tables(User)
    batch = client.batch_writer()
    with pytest.raises(TypeError, match="User has unique attributes"):
        await batch.put(User(user_id="u1", email="a@example.com", name="Ada"))
    with pytest.raises(TypeError, match="User has unique attributes"):
        await batch.delete(User.user_id.eq("u1"))
    assert len(batch) == 0
    with pytest.raises(ValueError, match="flush_size must be at least 1"):
        client.batch_writer(flush_size=0)


async def test_an_invalid_instance_is_refused_when_queued_also_with_hooks(jobs: dynamoxy.Repository[Job]) -> None:
    job = Job(job_id="j1")
    job.__dict__["state"] = "x" * 11  # as a value changed in place: no assignment validated it
    batch = jobs.client.batch_writer()
    with pytest.raises(dynamoxy.ValidationError, match="state"):
        await batch.put(job)
    assert len(batch) == 0, "one invalid instance does not fail the flush of the others"


async def test_a_put_cancelled_in_its_before_hook_is_not_queued(jobs: dynamoxy.Repository[Job]) -> None:
    started = asyncio.Event()

    async def wait(job: Job, context: dynamoxy.HookContext) -> None:
        if job.job_id == "j2" and not started.is_set():
            started.set()
            await asyncio.Event().wait()

    jobs.client.hook("before_save", Job)(wait)
    batch = jobs.client.batch_writer()
    await batch.put(Job(job_id="j1"))
    job = Job(job_id="j2")
    put = asyncio.create_task(batch.put(job))
    await started.wait()
    put.cancel()
    with pytest.raises(asyncio.CancelledError):
        await put
    assert len(batch) == 1
    await batch.put(job)
    await batch.flush()
    assert await stored_ids(jobs) == ["j1", "j2"]


async def test_a_flush_cancelled_while_it_waits_for_an_earlier_one_keeps_its_writes(
    jobs: dynamoxy.Repository[Job],
) -> None:
    client = jobs.client
    sent, hold = asyncio.Event(), asyncio.Event()

    async def held(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "BatchWriteItem" and not sent.is_set():
            sent.set()
            await hold.wait()
        return await call_next(request)

    client.use(held)
    batch = client.batch_writer()
    await batch.put(Job(job_id="j1", state="old"))
    first = asyncio.create_task(batch.flush())
    await sent.wait()
    await batch.put(Job(job_id="j1", state="new"))
    await batch.put(Job(job_id="j2"))
    second = asyncio.create_task(batch.flush())  # waits: the first is sending j1
    for _ in range(5):
        await asyncio.sleep(0)
    second.cancel()
    with pytest.raises(asyncio.CancelledError):
        await second
    assert len(batch) == 2
    hold.set()
    await first
    await batch.flush()
    assert (await jobs.get_or_raise(Job.job_id.eq("j1"), consistent=True)).state == "new"
    assert await stored_ids(jobs) == ["j1", "j2"]
    assert (batch._queued, batch._sending) == ({}, {}), "a long-lived writer keeps nothing of what it wrote"


async def test_a_write_a_newer_one_replaced_does_not_finalize_its_instance(
    jobs: dynamoxy.Repository[Job], calls: list[tuple[str, str]]
) -> None:
    client = jobs.client
    sent, hold = asyncio.Event(), asyncio.Event()

    async def held(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "BatchWriteItem" and not sent.is_set():
            sent.set()
            await hold.wait()
        return await call_next(request)

    client.use(held)
    batch = client.batch_writer()
    first_job, replaced, other, last = (
        Job(job_id="j1", state="1"),
        Job(job_id="j1", state="2"),
        Job(job_id="j2"),
        Job(job_id="j1", state="3"),
    )
    await batch.put(first_job)
    first = asyncio.create_task(batch.flush())
    await sent.wait()
    await batch.put(replaced)
    await batch.put(other)
    second = asyncio.create_task(batch.flush())  # waits: the first is sending j1
    for _ in range(5):
        await asyncio.sleep(0)
    await batch.put(last)
    hold.set()
    await asyncio.gather(first, second)
    await batch.flush()
    assert (first_job.is_loaded, replaced.is_loaded, other.is_loaded, last.is_loaded) == (True, False, True, True)
    assert calls.count(("after_save", "j1")) == 2, "of the writes that were made"
    assert (await jobs.get_or_raise(Job.job_id.eq("j1"), consistent=True)).state == "3"


async def test_a_failing_after_hook_is_raised_once_every_instance_is_final(
    jobs: dynamoxy.Repository[Job], calls: list[tuple[str, str]]
) -> None:
    written = [Job(job_id="fails-1"), Job(job_id="j2"), Job(job_id="fails-3")]
    batch = jobs.client.batch_writer()
    for job in written:
        await batch.put(job)
    with pytest.raises(RuntimeError, match="after_save of fails-1"):
        await batch.flush()
    assert all(job.is_loaded for job in written)
    assert [job_id for hook, job_id in calls if hook == "after_save"] == ["fails-1", "j2", "fails-3"]
    assert (len(batch), batch.written) == (0, 3)


async def test_unprocessed_writes_are_reported_also_when_a_hook_fails() -> None:
    async with testing.memory_client(tables=(Job, Event), batch_max_rounds=1) as client:
        batch = client.batch_writer()
        await batch.put(Job(job_id="fails-1"))
        await batch.put_item("events", {"stream": "s", "seq": 1, "kind": "a"})
        testing.inject_fault(client, operation="BatchWriteItem", unprocessed=True, table="events", times=1)
        with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await batch.flush()
        assert [kind for kind, _ in caught.value.unprocessed] == ["put"]
        assert isinstance(caught.value.__cause__, RuntimeError), "the hook's error is the cause"


class Reading(Model, table="batch-writer-readings"):
    """Everything that a write sets on its instance."""

    sensor: Attr[str] = partition_key()
    seq: Attr[int] = dynamoxy.sort_key()
    value: Attr[int] = field(default=0)
    tags: Attr[list[str]] = field(default_factory=list)
    label: Attr[str | None] = field(template="{sensor}/{value}")
    expires_at: Attr[datetime | None] = dynamoxy.ttl(default=None)
    created_at: Attr[datetime | None] = dynamoxy.created_at()
    updated_at: Attr[datetime | None] = dynamoxy.updated_at()
    version: Attr[str | None] = dynamoxy.version()


class PlainReading(Model, table="batch-writer-plain"):
    sensor: Attr[str] = partition_key()
    value: Attr[int] = field(default=0)
    clicks: Attr[int] = field(default=0)


class LabelledReading(Model, table="batch-writer-labelled"):
    sensor: Attr[str] = partition_key()
    site: Attr[str] = field()
    room: Attr[str] = field()
    label: Attr[str] = field(template="{site}#{room}")


class PydanticReading(dynamoxy.PydanticModel, table="batch-writer-pydantic"):
    sensor: Annotated[str, dynamoxy.PartitionKey()]
    seq: Annotated[int, dynamoxy.SortKey()]
    value: int = 0
    tags: list[str] = Field(default_factory=list)
    expires_at: Annotated[datetime | None, dynamoxy.TTL()] = None
    created_at: Annotated[datetime | None, dynamoxy.CreatedAt()] = None
    version: Annotated[str | None, dynamoxy.Version()] = None


async def raw(client: dynamoxy.Client, model: Any) -> list[dict[str, Any]]:
    items = await client.model(model).table.scan(consistent=True).all()
    return sorted(items, key=lambda item: item.get("seq", 0))


@pytest.mark.parametrize("flush_size", [1, 7, 100])
@pytest.mark.parametrize("hooked", [False, True])
@pytest.mark.parametrize("model", [Reading, PydanticReading])
async def test_one_instance_is_put_for_several_items(
    client: dynamoxy.Client, model: Any, hooked: bool, flush_size: int
) -> None:
    """Every item is as it was at its put(), also when flushes in between made the instance a stored one."""
    await client.create_tables(model)
    saved: list[tuple[int, int, bool]] = []
    if hooked:
        client.hooks.add("before_save", lambda reading, _: setattr(reading, "value", reading.value + 1), model)
        client.hooks.add("after_save", lambda one, _: saved.append((one.seq, one.value, one.is_loaded)), model)
    reused = model(sensor="s", seq=0)
    async with client.batch_writer(flush_size=flush_size) as batch:
        for seq in range(30):
            reused.seq, reused.value = seq, seq * 10
            reused.tags.append(str(seq))
            await batch.put(reused)
    items = await raw(client, model)
    assert batch.written == 30
    assert [(item["seq"], item["value"]) for item in items] == [(seq, seq * 10 + hooked) for seq in range(30)]
    assert [len(item["tags"]) for item in items] == list(range(1, 31))
    assert len({item["version"] for item in items}) == 30
    assert all(item["created_at"] == item.get("updated_at", item["created_at"]) for item in items), "its own times"
    if hooked:
        assert sorted(saved) == [(seq, seq * 10 + 1, True) for seq in range(30)], "each hook has the item written"
    reused.value = 5
    await client.model(model).save(reused)  # it is the last item now, with its version
    assert (await raw(client, model))[29]["value"] == 5 + hooked


async def test_an_instance_that_was_read_is_not_put_under_another_key(client: dynamoxy.Client) -> None:
    await client.create_tables(Reading)
    reading = await client.model(Reading).create(Reading(sensor="s", seq=1))
    batch = client.batch_writer()
    reading.seq = 2
    with pytest.raises(ValueError, match="cannot change keys"):
        await batch.put(reading)
    reading.seq = 1
    await batch.put(reading)
    await batch.flush()
    await client.model(Reading).refresh(reading)
    reading.seq = 2
    with pytest.raises(ValueError, match="cannot change keys"):  # read since the flush
        await batch.put(reading)


@pytest.mark.parametrize("how", ["read", "created", "read between the put and the flush"])
async def test_a_flush_does_not_let_an_instance_that_was_read_change_its_key(client: dynamoxy.Client, how: str) -> None:
    await client.create_tables(Reading)
    readings = client.model(Reading)
    reading = await readings.create(Reading(sensor="s", seq=1))
    if how == "read":
        reading = await readings.get_or_raise(Reading.sensor.eq("s"), Reading.seq.eq(1), consistent=True)
    elif how != "created":
        reading = Reading(sensor="s", seq=1)
    batch = client.batch_writer()
    for _ in range(2):
        await batch.put(reading)
        if how == "read between the put and the flush":
            await readings.refresh(reading)
        await batch.flush()
        await readings.refresh(reading)
        await batch.put(reading)
        await batch.flush()
    reading.seq = 2
    with pytest.raises(ValueError, match="cannot change keys"):
        await batch.put(reading)
    assert [item["seq"] for item in await raw(client, Reading)] == [1]


async def test_an_item_does_not_get_the_times_of_one_that_was_flushed_twice(client: dynamoxy.Client) -> None:
    await client.create_tables(Reading)
    reading = Reading(sensor="s", seq=1)
    batch = client.batch_writer()
    for _ in range(2):
        await batch.put(reading)
        await batch.flush()
    first = reading.created_at
    assert first is not None
    await asyncio.sleep(0.02)  # longer than a tick of Windows' clock
    reading.seq = 2
    await batch.put(reading)
    await batch.flush()
    one, two = await raw(client, Reading)
    assert Reading.from_item(one).created_at == first
    assert two["created_at"] == two["updated_at"] != one["created_at"]


async def test_none_assigned_after_a_put_stays_an_unsaved_change(client: dynamoxy.Client) -> None:
    await client.create_tables(PydanticReading)
    when = datetime(2030, 1, 1, 12, 0, 0, 987654, tzinfo=UTC)
    reading = PydanticReading(sensor="s", seq=1, expires_at=when)
    batch = client.batch_writer()
    await batch.put(reading)
    reading.expires_at = None
    await batch.flush()
    assert reading.expires_at is None
    assert len(dynamoxy.changes(reading)) == 1


async def test_what_changed_since_a_put_is_an_unsaved_change(client: dynamoxy.Client) -> None:
    await client.create_tables(Reading)
    readings = client.model(Reading)
    early, late = datetime(2030, 1, 1, tzinfo=UTC), datetime(2031, 1, 1, tzinfo=UTC)
    reading = Reading(sensor="s", seq=1, value=1, tags=["a"], expires_at=early)
    batch = client.batch_writer()
    await batch.put(reading)
    reading.value, reading.expires_at = 2, late
    reading.tags.append("b")
    assert (reading.version, reading.created_at, reading.is_loaded) == (None, None, False), "nothing is written yet"
    await batch.flush()

    (stored,) = await raw(client, Reading)
    assert (stored["value"], stored["tags"], stored["label"]) == (1, ["a"], "s/1")
    assert (reading.value, reading.tags, reading.expires_at) == (2, ["a", "b"], late)
    assert (reading.version, reading.created_at is not None, reading.is_loaded) == (stored["version"], True, True)
    changed = await readings.update(reading, *dynamoxy.changes(reading))
    assert (changed.value, changed.tags, changed.expires_at) == (2, ["a", "b"], late)
    assert changed.label == "s/2"
    await readings.save(changed)


async def test_an_instance_moved_on_since_its_put_keeps_what_it_holds(client: dynamoxy.Client) -> None:
    await client.create_tables(Reading)
    reading = Reading(sensor="s", seq=1)
    batch = client.batch_writer()
    await batch.put(reading)
    reading.seq = 2
    await batch.flush()
    assert (reading.is_loaded, reading.version) == (False, None)
    await client.model(Reading).create(reading)
    assert [item["seq"] for item in await raw(client, Reading)] == [1, 2]


async def saved(readings: dynamoxy.Repository[PlainReading], reading: PlainReading) -> None:
    await readings.save(reading)


async def updated(readings: dynamoxy.Repository[PlainReading], reading: PlainReading) -> None:
    await readings.update(reading, PlainReading.clicks.add(1))


async def committed(readings: dynamoxy.Repository[PlainReading], reading: PlainReading) -> None:
    async with readings.client.transaction() as tx:
        tx.save(reading)


async def deleted(readings: dynamoxy.Repository[PlainReading], reading: PlainReading) -> None:
    await readings.delete(reading)


async def batch_deleted(readings: dynamoxy.Repository[PlainReading], reading: PlainReading) -> None:
    await readings.batch_delete([reading])


async def flushed_elsewhere(readings: dynamoxy.Repository[PlainReading], reading: PlainReading) -> None:
    async with readings.client.batch_writer() as other:
        await other.put(reading)


@pytest.mark.parametrize("loaded", [False, True])
@pytest.mark.parametrize("write", [saved, updated, committed, deleted, batch_deleted, flushed_elsewhere])
async def test_a_queued_put_does_not_undo_a_later_write_of_its_instance(
    client: dynamoxy.Client, write: Callable[[Any, Any], Awaitable[None]], loaded: bool
) -> None:
    await client.create_tables(PlainReading)
    readings = client.model(PlainReading)
    reading = PlainReading(sensor="s", value=1)
    if loaded:
        await readings.create(reading)
    elif write is updated:
        await readings.create(PlainReading(sensor="s", value=1))
    batch = client.batch_writer()
    await batch.put(reading)
    await batch.put(PlainReading(sensor="other"))
    reading.value = 2
    await write(readings, reading)
    left = await readings.get(PlainReading.sensor.eq("s"), consistent=True)
    await batch.flush()
    assert await readings.get(PlainReading.sensor.eq("s"), consistent=True) == left
    assert (batch.written, len(batch), batch._queued) == (1, 0, {})
    if left is not None:
        reading.value = 3
        await readings.save(reading)


class RuledReading(Model, table="batch-writer-ruled"):
    """Its ``patch()`` writes the whole item, for the hook."""

    sensor: Attr[str] = partition_key()
    value: Attr[int] = field(default=0)

    @dynamoxy.before_save
    def on_before_save(self) -> None:
        self.sensor = self.sensor.lower()


@pytest.mark.parametrize("fails", [False, True])
async def test_a_queued_put_does_not_undo_a_later_patch_of_the_whole_item(client: dynamoxy.Client, fails: bool) -> None:
    await client.create_tables(RuledReading)
    readings = client.model(RuledReading)
    reading = await readings.create(RuledReading(sensor="s", value=1))
    batch = client.batch_writer()
    await batch.put(reading)

    def fail(_: RuledReading, __: dynamoxy.HookContext) -> None:
        raise RuntimeError("after_save")

    if fails:
        client.hooks.add("after_save", fail, RuledReading)
        with pytest.raises(RuntimeError, match="after_save"):
            await readings.patch(reading, {"value": 2}, fields=["value"])
    else:
        await readings.patch(reading, {"value": 2}, fields=["value"])
    await batch.flush()
    assert (await readings.get_or_raise(RuledReading.sensor.eq("s"), consistent=True)).value == 2


async def test_a_queued_put_does_not_undo_a_later_update_whose_item_did_not_load(client: dynamoxy.Client) -> None:
    await client.create_tables(PlainReading)
    readings = client.model(PlainReading)
    reading = await readings.create(PlainReading(sensor="s", value=1))
    batch = client.batch_writer()
    await batch.put(reading)
    broken = True

    def fail(_: PlainReading, __: dynamoxy.HookContext) -> None:
        if broken:
            raise RuntimeError("after_load")

    client.hooks.add("after_load", fail, PlainReading)
    with pytest.raises(RuntimeError, match="after_load"):
        await readings.update(reading, PlainReading.clicks.add(1))
    broken = False
    await readings.refresh(reading)
    await batch.flush()
    assert (await readings.get_or_raise(PlainReading.sensor.eq("s"), consistent=True)).clicks == 1


async def test_a_put_queued_while_an_update_is_planned_again_is_written(client: dynamoxy.Client) -> None:
    """The put was made after the update was called, whichever of its requests is the one that is stored."""
    await client.create_tables(LabelledReading)
    readings = client.model(LabelledReading)
    reading = await readings.create(LabelledReading(sensor="s", site="a", room="1"))
    batch = client.batch_writer()
    sent = 0

    async def meanwhile(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        nonlocal sent
        if request.operation == "UpdateItem":
            sent += 1
            if sent == 1:
                await readings.table.update({"sensor": "s"}, dynamoxy.F("site").set("b"))
                await batch.put(reading)
        return await call_next(request)

    client.use(meanwhile)
    await readings.update(reading, LabelledReading.room.set("2"))
    assert sent == 3, "the update was planned again after the other writer's"
    await batch.flush()
    assert batch.written == 1


async def test_a_later_write_of_a_reused_instance_does_not_replace_the_put_of_its_former_item(
    client: dynamoxy.Client,
) -> None:
    await client.create_tables(PlainReading)
    readings = client.model(PlainReading)
    reading = PlainReading(sensor="one", value=1)
    batch = client.batch_writer()
    await batch.put(reading)
    reading.sensor = "two"
    await readings.save(reading)
    await batch.flush()
    items = await readings.table.scan(consistent=True).all()
    assert sorted(item["sensor"] for item in items) == ["one", "two"]


@pytest.mark.parametrize("write", [saved, updated, committed, deleted, batch_deleted, flushed_elsewhere])
async def test_a_write_made_before_a_put_and_answered_after_it_does_not_replace_it(
    client: dynamoxy.Client, write: Callable[[Any, Any], Awaitable[None]]
) -> None:
    await client.create_tables(PlainReading)
    readings = client.model(PlainReading)
    reading = await readings.create(PlainReading(sensor="s", value=1))
    sent, answer = asyncio.Event(), asyncio.Event()

    async def held(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        sent.set()
        await answer.wait()
        return response

    remove = client.use(held)
    writing = asyncio.ensure_future(write(readings, reading))
    await sent.wait()
    batch = client.batch_writer()
    reading.value = 2
    await batch.put(reading)
    answer.set()
    await writing
    remove()
    await batch.flush()
    assert batch.written == 1
    assert (await readings.get_or_raise(PlainReading.sensor.eq("s"), consistent=True)).value == 2


@pytest.mark.parametrize("first", [0, 1])
async def test_the_later_of_two_writers_puts_of_one_instance_wins(client: dynamoxy.Client, first: int) -> None:
    await client.create_tables(PlainReading)
    reading = PlainReading(sensor="s", value=1)
    writers = [client.batch_writer(), client.batch_writer()]
    await writers[0].put(reading)
    reading.value = 2
    await writers[1].put(reading)
    await writers[first].flush()
    await writers[1 - first].flush()
    assert writers[1].written == 1
    stored = await client.model(PlainReading).get_or_raise(PlainReading.sensor.eq("s"), consistent=True)
    assert stored.value == 2


async def test_a_hook_that_rewrites_the_key_leaves_an_item_its_created_at(client: dynamoxy.Client) -> None:
    await client.create_tables(Reading)
    seen: list[datetime | None] = []

    def lower(reading: Reading, _: dynamoxy.HookContext) -> None:
        seen.append(reading.created_at)
        reading.sensor = reading.sensor.lower()

    client.hooks.add("before_save", lower, Reading)
    reading = Reading(sensor="S", seq=1)
    batch = client.batch_writer()
    created = []
    for sensor in ("S", "S", "T"):
        reading.sensor = sensor
        await batch.put(reading)
        await batch.flush()
        created.append(reading.created_at)
        await asyncio.sleep(0.02)  # longer than a tick of Windows' clock
    assert created[0] == created[1] != created[2]
    assert seen[2] is None, "a new item, as the hooks of the first one saw it"
    times = {item["sensor"]: Reading.from_item(item).created_at for item in await raw(client, Reading)}
    assert times == {"s": created[0], "t": created[2]}


async def test_a_later_write_to_another_table_does_not_replace_a_put() -> None:
    async with (
        testing.memory_client(tables=(PlainReading,)) as client,
        testing.memory_client(tables=(PlainReading,)) as other,
    ):
        reading = PlainReading(sensor="s", value=1)
        batch = client.batch_writer()
        await batch.put(reading)
        await other.model(PlainReading).put(reading)
        await batch.flush()
        assert [item["value"] for item in testing.items(client, PlainReading)] == [1]


@pytest.mark.parametrize("last", ["put", "delete"])
async def test_the_last_of_a_put_and_a_delete_of_one_instance_wins(client: dynamoxy.Client, last: str) -> None:
    await client.create_tables(PlainReading)
    readings = client.model(PlainReading)
    reading = await readings.create(PlainReading(sensor="s", value=1))
    batch = client.batch_writer()
    for kind in ("delete", "put") if last == "put" else ("put", "delete"):
        await (batch.put(reading) if kind == "put" else batch.delete(reading))
    await batch.flush()
    assert reading.is_loaded == (last == "put")
    found = await readings.get(PlainReading.sensor.eq("s"), consistent=True)
    assert (found is not None) == (last == "put")


@pytest.mark.parametrize("first", ["put", "delete"])
async def test_a_put_queued_while_an_earlier_write_of_its_instance_is_sent_is_written(
    client: dynamoxy.Client, first: str
) -> None:
    await client.create_tables(Reading)
    sent, answer = asyncio.Event(), asyncio.Event()

    async def held(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        response = await call_next(request)
        if not sent.is_set():
            sent.set()
            await answer.wait()
        return response

    reading = Reading(sensor="s", seq=1, value=1)
    batch = client.batch_writer()
    await (batch.put(reading) if first == "put" else batch.delete(reading))
    remove = client.use(held)
    flushing = asyncio.create_task(batch.flush())
    await sent.wait()
    reading.value = 2
    await batch.put(reading)
    reading.value = 3
    answer.set()
    await flushing
    await batch.flush()
    remove()
    (stored,) = await raw(client, Reading)
    assert (stored["value"], reading.value) == (2, 3)
    assert stored["version"] == reading.version
    assert Reading.from_item(stored).created_at == reading.created_at
    await client.model(Reading).save(reading)


async def test_a_flush_made_again_sends_the_same_item(client: dynamoxy.Client) -> None:
    """Also when the first was applied: the version and the write id are the ones that its readers hold."""
    await client.create_tables(Reading)

    async def cut(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        await call_next(request)
        raise asyncio.CancelledError

    batch = client.batch_writer()
    reading = Reading(sensor="s", seq=1, value=1)
    await batch.put(reading)
    remove = client.use(cut)
    with pytest.raises(asyncio.CancelledError):
        await batch.flush()
    remove()
    before = await raw(client, Reading)
    reading.value = 2
    assert not reading.is_loaded
    await batch.flush()
    assert await raw(client, Reading) == before
    assert reading.version == before[0]["version"]


async def test_unprocessed_puts_are_reported_as_they_were_queued() -> None:
    async with testing.memory_client(tables=(Reading,), batch_max_rounds=1) as client:
        reading = Reading(sensor="s", seq=1, value=1)
        batch = client.batch_writer()
        await batch.put(reading)
        reading.value = 2
        testing.inject_fault(client, operation="BatchWriteItem", unprocessed=True, times=1)
        with pytest.raises(dynamoxy.UnprocessedItemsError) as caught:
            await batch.flush()
        ((_, item),) = caught.value.unprocessed
        assert item["value"] == 1
        assert (len(batch), reading.is_loaded, reading.version) == (0, False, None)
        await batch.put(reading)
        await batch.flush()
        assert (await raw(client, Reading))[0]["value"] == 2


async def test_a_put_whose_instance_fell_behind_its_item_is_refused() -> None:
    async with testing.memory_client(tables=(PlainReading,)) as client:
        readings = client.model(PlainReading)
        reading = await readings.create(PlainReading(sensor="s"))
        batch = client.batch_writer()
        await batch.put(reading)
        await batch.put(PlainReading(sensor="other"))
        testing.inject_fault(client, operation="GetItem", error="access_denied", times=1)
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
            await readings.update(reading, PlainReading.clicks.add(1), token="t1")
        with pytest.raises(dynamoxy.ConditionalCheckFailedError, match="refresh"):
            await batch.flush()
        assert len(batch) == 1, "the other write stays queued"
        await batch.flush()
        assert (await readings.refresh(reading)).clicks == 1


async def test_reused_instances_are_deleted_with_hooks_of_each(client: dynamoxy.Client) -> None:
    await client.create_tables(Reading)
    readings = client.model(Reading)
    await readings.batch_put([Reading(sensor="s", seq=seq) for seq in range(3)])
    called: list[tuple[str, int]] = []
    client.hooks.add("before_delete", lambda one, _: called.append(("before", one.seq)), Reading)
    client.hooks.add("after_delete", lambda one, _: called.append(("after", one.seq)), Reading)
    reused = Reading(sensor="s", seq=0)
    async with client.batch_writer() as batch:
        for seq in range(3):
            reused.seq = seq
            await batch.delete(reused)
    assert called == [("before", 0), ("before", 1), ("before", 2), ("after", 0), ("after", 1), ("after", 2)]
    assert await raw(client, Reading) == []


async def test_raw_items_are_written_as_they_were_queued(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    item: dict[str, Any] = {"stream": "s", "seq": 0, "kind": "k", "data": {"tags": []}}
    async with client.batch_writer() as batch:
        for seq in range(3):
            item["seq"] = seq
            item["data"]["tags"].append(seq)
            await batch.put_item("events", item)
    items = await client.table("events").scan(consistent=True).all()
    assert sorted((item["seq"], len(item["data"]["tags"])) for item in items) == [(0, 1), (1, 2), (2, 3)]


async def test_a_key_that_a_hook_makes_is_the_items(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)

    def number(event: Event, _: dynamoxy.HookContext) -> None:
        event.seq = int(event.kind)

    client.hooks.add("before_save", number, Event)
    event = Event(stream="s", seq=0, kind="0")
    async with client.batch_writer(flush_size=2) as batch:
        for kind in range(5):
            event.kind = str(kind)
            await batch.put(event)
    items = await client.table("events").scan(consistent=True).all()
    assert sorted((item["seq"], item["kind"]) for item in items) == [(kind, str(kind)) for kind in range(5)]


class Arrival(Model, table="arrivals"):
    gate: Attr[str] = partition_key()
    sk: Attr[str] = sort_key(template="AT#{created_at}#{seq}")
    created_at: Attr[datetime] = dynamoxy.created_at()
    seq: Attr[int] = field(default=0)
    note: Attr[str] = field(default="")


async def test_a_put_tells_its_instance_the_key_that_is_made_of_its_time(client: dynamoxy.Client) -> None:
    await client.create_tables(Arrival)
    arrivals = client.model(Arrival)
    arrival, reused = Arrival(gate="a"), Arrival(gate="b")
    async with client.batch_writer() as batch:
        await batch.put(arrival)
        for seq in range(3):
            reused.seq = seq
            await batch.put(reused)
    assert arrival.is_loaded
    assert reused.is_loaded
    assert reused.sk.endswith("#2"), "it is the item of its last put"
    # Without its time and key, a save() would write a second item.
    arrival.note = reused.note = "saved"
    await arrivals.save(arrival)
    await arrivals.save(reused)
    assert [item.note for item in await arrivals.query(Arrival.gate.eq("a")).all()] == ["saved"]
    assert [item.note for item in await arrivals.query(Arrival.gate.eq("b")).all()] == ["", "", "saved"]


@pytest.mark.parametrize("how", ["update", "save", "read", "batch after update"])
async def test_an_instance_written_in_another_way_since_its_flush_keeps_its_key(
    client: dynamoxy.Client, how: str
) -> None:
    """Only what batch writers alone wrote is reused for another item: DynamoDB cannot change a key."""
    await client.create_tables(Reading)
    readings = client.model(Reading)
    reading = Reading(sensor="s", seq=0)
    async with client.batch_writer() as batch:
        await batch.put(reading)
        await batch.flush()
        if how == "save":
            await readings.save(reading)
        elif how == "read":
            await readings.refresh(reading, consistent=True)
        else:
            await readings.update(reading, Reading.value.set(5))
        if how == "batch after update":
            await batch.put(reading)
            await batch.flush()
        stored = await raw(client, Reading)
        reading.seq = 1
        with pytest.raises(ValueError, match="key of this instance changed"):
            await batch.put(reading)
    assert await raw(client, Reading) == stored


async def test_a_reused_instance_keeps_a_time_of_the_application_and_not_one_of_its_former_item(
    client: dynamoxy.Client,
) -> None:
    await client.create_tables(Reading)
    reading = Reading(sensor="s", seq=0)
    given = datetime(2020, 1, 1, tzinfo=UTC)
    async with client.batch_writer() as batch:
        await batch.put(reading)
        await batch.flush()
        first = reading.created_at
        await batch.put(reading)  # the same item again: it is as old as it was
        await batch.flush()
        reading.seq, reading.created_at = 1, given
        await batch.put(reading)
        await batch.flush()
        reading.seq, reading.created_at = 2, None
        await batch.put(reading)
    items = await raw(client, Reading)
    created = [datetime.fromisoformat(item["created_at"]) for item in items]
    assert created[:2] == [first, given]
    assert first is not None
    assert created[2] > first


@pytest.mark.parametrize("applied", [True, False])
async def test_an_unprocessed_put_may_have_been_applied(applied: bool) -> None:
    """A value set back to what it was before the put is a change, as the item may hold the one of the put."""
    async with testing.memory_client(tables=(PlainReading,), batch_max_rounds=1) as client:
        readings = client.model(PlainReading)
        reading = await readings.create(PlainReading(sensor="s", value=1))
        reading.value = 2

        async def lose(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
            requests = request.params.get("requests")
            if request.operation != "BatchWriteItem":
                return await call_next(request)
            if not applied:
                request.params["requests"] = [("batch-writer-plain", "put", {"sensor": "other"})]
            answer = await call_next(request)
            answer.output["unprocessed"] = requests
            return answer

        client.use(lose)
        batch = client.batch_writer()
        await batch.put(reading)
        with pytest.raises(dynamoxy.UnprocessedItemsError):
            await batch.flush()
        assert batch.written == 0
        reading.value = 1
        await readings.update(reading, PlainReading.clicks.add(1))
        assert (reading.value, reading.clicks) == (1, 1)
        await readings.save(reading)
        stored = await readings.get_or_raise(PlainReading.sensor.eq("s"), consistent=True)
        assert (stored.value, stored.clicks) == (1, 1)


async def test_a_block_that_raised_flushes_again_from_the_next_block_on(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    batch = client.batch_writer(flush_size=2)
    with pytest.raises(RuntimeError):  # noqa: PT012
        async with batch:
            await batch.put(Event(stream="s", seq=0, kind="k"))
            raise RuntimeError
    await batch.put(Event(stream="s", seq=1, kind="k"))
    assert (len(batch), batch.written) == (2, 0), "nothing is sent behind the back of who handles the error"
    async with batch:
        await batch.put(Event(stream="s", seq=2, kind="k"))
        assert (len(batch), batch.written) == (0, 3)


async def test_an_empty_flush_sends_nothing(client: dynamoxy.Client) -> None:
    await client.create_tables(Event)
    sent: list[str] = []

    async def record(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        sent.append(request.operation)
        return await call_next(request)

    client.use(record)
    batch = client.batch_writer()
    await batch.flush()
    async with batch:
        pass
    assert sent == []


async def test_the_after_delete_hook_of_a_reused_instance_gets_one_that_is_not_stored(client: dynamoxy.Client) -> None:
    await client.create_tables(Reading)
    readings = client.model(Reading)
    reused = await readings.create(Reading(sensor="s", seq=0))
    seen: list[tuple[int, bool]] = []
    client.hooks.add("after_delete", lambda one, _: seen.append((one.seq, one.is_loaded)), Reading)
    async with client.batch_writer() as batch:
        await batch.delete(reused)
        reused.seq = 7
    assert seen == [(0, False)]
    assert reused.seq == 7


async def test_an_instance_that_fell_behind_may_be_deleted() -> None:
    async with testing.memory_client(tables=(PlainReading,)) as client:
        readings = client.model(PlainReading)
        reading = await readings.create(PlainReading(sensor="s"))
        batch = client.batch_writer()
        await batch.delete(reading)
        testing.inject_fault(client, operation="GetItem", error="access_denied", times=1)
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
            await readings.update(reading, PlainReading.clicks.add(1), token="t1")
        await batch.flush()
        assert await raw(client, PlainReading) == []


async def test_a_flush_waits_for_an_earlier_one_of_the_same_key(client: dynamoxy.Client) -> None:
    """The older put is held before it is sent: the newer one must not overtake it."""
    await client.create_tables(PlainReading)
    batch = client.batch_writer()
    held, release = asyncio.Event(), asyncio.Event()

    async def hold(request: dynamoxy.Request, call_next: dynamoxy.CallNext) -> dynamoxy.Response:
        if request.operation == "BatchWriteItem" and not held.is_set():
            held.set()
            await release.wait()
        return await call_next(request)

    client.use(hold)
    await batch.put(PlainReading(sensor="s", value=1))
    older = asyncio.create_task(batch.flush())
    await held.wait()
    await batch.put(PlainReading(sensor="s", value=2))
    newer = asyncio.create_task(batch.flush())
    for _ in range(20):
        await asyncio.sleep(0)
    assert not newer.done()
    release.set()
    await asyncio.gather(older, newer)
    assert [item["value"] for item in await raw(client, PlainReading)] == [2]


async def test_a_hook_that_gives_a_reused_instance_its_former_key_again_leaves_the_item_its_time(
    client: dynamoxy.Client,
) -> None:
    await client.create_tables(Reading)

    def first(reading: Reading, _: dynamoxy.HookContext) -> None:
        reading.seq = 0

    client.hooks.add("before_save", first, Reading)
    reading = Reading(sensor="s", seq=0)
    async with client.batch_writer() as batch:
        await batch.put(reading)
        await batch.flush()
        created = reading.created_at
        reading.seq, reading.value = 5, 1
        await batch.put(reading)
    [item] = await raw(client, Reading)
    assert created is not None
    assert (item["value"], item["created_at"]) == (1, created.isoformat(timespec="microseconds"))
    reading.value = 2
    await client.model(Reading).save(reading)  # it is the item's instance still


async def test_the_last_put_of_an_instance_whose_key_is_made_of_its_time_is_its_item(client: dynamoxy.Client) -> None:
    await client.create_tables(Arrival)
    arrival = Arrival(gate="a")
    async with client.batch_writer() as batch:
        for number in range(3):
            arrival.note = str(number)
            await batch.put(arrival)
            await asyncio.sleep(0.02)  # another time for each, also where the clock is coarse
    items = await client.model(Arrival).table.scan(consistent=True).all()
    assert {item["note"]: item["sk"] for item in items}.get("2") == arrival.sk
    assert len(items) == 3


async def test_an_instance_stays_bound_to_the_repository_that_read_it(client: dynamoxy.Client) -> None:
    class Readings(dynamoxy.Repository[PlainReading]):
        saved = 0

        async def save(self, item: PlainReading, *, condition: dynamoxy.Condition | None = None) -> PlainReading:
            self.saved += 1
            return await super().save(item, condition=condition)

    await client.create_tables(PlainReading)
    readings = Readings(client)
    reading = await readings.create(PlainReading(sensor="s"))
    async with client.batch_writer() as batch:
        await batch.put(reading)
    await reading.save()
    assert readings.saved == 1, "its own save(), not that of client.model()"


async def test_what_happened_to_an_instances_former_item_does_not_concern_its_next() -> None:
    """A put is queued, and its instance reused: a write of the next item that fell behind does not refuse the put."""
    async with testing.memory_client(tables=(PlainReading,)) as client:
        readings = client.model(PlainReading)
        await readings.create(PlainReading(sensor="b"))
        reading = PlainReading(sensor="a", value=7)
        batch = client.batch_writer()
        await batch.put(reading)
        reading.sensor = "b"
        testing.inject_fault(client, operation="GetItem", error="access_denied", times=1)
        with pytest.raises(dynamoxy.WriteOutcomeUnknownError):
            await readings.update(reading, PlainReading.clicks.add(1), token="t1")
        await batch.flush()
        assert await readings.get(PlainReading.sensor.eq("a"), consistent=True) is not None
        assert reading.sensor == "b"
