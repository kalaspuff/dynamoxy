"""What a batch writer does around its requests: hooks, duplicates, cancelled flushes, errors of hooks."""

from __future__ import annotations

import asyncio
from collections.abc import Iterator

import pytest

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key, testing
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
        assert calls == [], "the hooks run at the flush"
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


async def test_a_flush_cancelled_in_a_before_hook_keeps_every_write(jobs: dynamoxy.Repository[Job]) -> None:
    started = asyncio.Event()

    async def wait(job: Job, context: dynamoxy.HookContext) -> None:
        if job.job_id == "j2" and not started.is_set():
            started.set()
            await asyncio.Event().wait()

    jobs.client.hook("before_save", Job)(wait)
    batch = jobs.client.batch_writer()
    for job_id in ("j1", "j2", "j3"):
        await batch.put(Job(job_id=job_id))
    flush = asyncio.create_task(batch.flush())
    await started.wait()
    flush.cancel()
    with pytest.raises(asyncio.CancelledError):
        await flush
    assert (len(batch), await stored_ids(jobs)) == (3, [])
    await batch.flush()
    assert await stored_ids(jobs) == ["j1", "j2", "j3"]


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


@pytest.mark.parametrize("hooked", [False, True])
async def test_an_instance_whose_key_changed_since_it_was_queued_replaces_no_item(
    client: dynamoxy.Client, hooked: bool
) -> None:
    """An instance reused in a loop: the first item was missing, and counted as written."""
    await client.create_tables(Event)
    events = client.model(Event)
    if hooked:
        client.hooks.add("before_save", lambda _, __: None, Event)
    reused = Event(stream="reused", seq=0, kind="k")
    batch = client.batch_writer()
    await batch.put(reused)
    for seq in range(100, 130):  # more than a request takes: DynamoDB does not see the key twice
        await batch.put(Event(stream="reused", seq=seq, kind="k"))
    reused.seq = 1
    await batch.put(reused)
    with pytest.raises(dynamoxy.ValidationError, match="changed after put"):
        await batch.flush()
    assert batch.written == 0
    await batch.flush()  # the others stayed queued
    assert batch.written == 31
    assert await events.query(Event.stream.eq("reused")).count() == 31


async def test_a_key_that_a_hook_makes_is_written_by_a_flush_made_again() -> None:
    async with testing.memory_client(tables=(Event,)) as client:

        def number(event: Event, _: dynamoxy.HookContext) -> None:
            event.seq = event.seq or 7

        client.hooks.add("before_save", number, Event)
        batch = client.batch_writer()
        await batch.put(Event(stream="s", seq=0, kind="k"))
        remove = client.use(_cancelled)
        with pytest.raises(asyncio.CancelledError):
            await batch.flush()
        remove()
        await batch.flush()
        assert [item["seq"] for item in testing.items(client, Event)] == [7]


@pytest.mark.parametrize("reused", [False, True])
async def test_a_flush_cut_in_a_hook_that_made_a_key_keeps_its_write(reused: bool) -> None:
    async with testing.memory_client(tables=(Event,)) as client:
        slow = True

        async def number(event: Event, _: dynamoxy.HookContext) -> None:
            event.seq = event.seq or 7
            if slow:
                raise asyncio.CancelledError

        client.hooks.add("before_save", number, Event)
        batch = client.batch_writer()
        event = Event(stream="s", seq=0, kind="k")
        await batch.put(event)
        with pytest.raises(asyncio.CancelledError):
            await batch.flush()
        slow = False
        if reused:  # for another item, which would take the place of the first one
            event.seq = 8
            with pytest.raises(dynamoxy.ValidationError, match="changed after put"):
                await batch.flush()
            return
        await batch.flush()
        assert [item["seq"] for item in testing.items(client, Event)] == [7]


async def _cancelled(_: dynamoxy.Request, __: dynamoxy.CallNext) -> dynamoxy.Response:
    raise asyncio.CancelledError
