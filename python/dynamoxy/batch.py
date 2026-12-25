"""Batch writes: many puts and deletes with ``BatchWriteItem`` (25 per request, parallel).

::

    async with client.batch_writer() as batch:
        for user in users:
            await batch.put(user)  # flushes every `flush_size` writes
        await batch.delete(old_user)
        await batch.put_item("events", {"pk": "e1", "sk": 1})

``put()`` runs the ``before_save`` hooks and prepares the item, and a flush writes that: what the application
changes afterwards is not part of it, and one instance can be put for several items, one after the other. Only
a later write of the instance itself (``save()``, ``update()``, ``delete()``) replaces a put that is queued for it.

Batches are not atomic and have no conditions. Requests for the same key are de-duplicated
(the last one wins). Unprocessed items, and the items of a request that failed with a retryable
error, are resent with backoff; whatever remains after every round, or after a request failed
with an error that is not retried or a clock skew error (which stops the flush), is raised as
:class:`dynamoxy.UnprocessedItemsError` (``.unprocessed``, the request's error in ``.error``),
and only the writes that were made update their instances and run ``after_*`` hooks. A flush
that is cut before it is answered keeps the writes queued: nothing is dropped. When the ``async with``
block raises, the writer writes nothing more, as a transaction: what is queued stays in it
(``len(batch)``), also what other tasks queue afterwards (no automatic flush), and
``await batch.flush()`` writes it. Flushes of one writer by several tasks keep the last write of
a key: a flush waits for an earlier one that is still sending the same key (resending
unprocessed items), and leaves out a write that a newer one replaced. Models with unique
attributes cannot be written in batches.
"""

from __future__ import annotations

import asyncio
import copy
import itertools
from typing import TYPE_CHECKING, Any, Self, overload

from dynamoxy._utils import MISSING, request_identity, stored_identity
from dynamoxy.errors import check_item_size, unprocessed_items_error, validation_error
from dynamoxy.repository import _Basis, _Hooked, note_loose
from dynamoxy.schema import _unshared, bound_repository, key_model

if TYPE_CHECKING:
    from collections.abc import Mapping
    from types import TracebackType

    from dynamoxy._pydantic import PydanticModel
    from dynamoxy.client import Client
    from dynamoxy.expressions import KeyValue
    from dynamoxy.models import Model
    from dynamoxy.repository import Repository
    from dynamoxy.schema import ModelState

type _Slot = tuple[str, Any]

__all__ = ["BatchWriter"]


class _Write:
    """A queued put or delete, as it will be sent."""

    __slots__ = (
        "basis",
        "held",
        "hooked",
        "identity",
        "instance",
        "item",
        "kind",
        "left",
        "number",
        "repository",
        "table",
        "values",
        "was",
    )

    def __init__(self, table: str, kind: str, item: dict[str, Any], identity: Any) -> None:
        self.table = table
        self.kind = kind
        self.item = item  # the item of a put, the key of a delete
        self.identity = identity  # its key, as it is compared
        self.instance: Any = None
        self.repository: Any = None
        # What the put gives its instance once it is answered (times, version, derived fields), and what the
        # instance held in those of these fields that the application may assign.
        self.values: dict[str, Any] = {}
        self.held: dict[str, Any] = {}
        self.basis: Any = None  # the _Basis of a put as it was queued
        self.hooked: _Hooked | None = None  # what its before_save hooks changed in the instance
        self.left: Any = None  # what the instance held as a delete was queued (ModelSchema.leaves)
        self.number = 0  # which put of its instance it is (ModelState.puts), or how many a delete followed
        self.was: Any = None  # a delete's instance as it was then, for its after_delete hook

    def of(self, repository: Repository[Any], instance: Any, state: ModelState | None) -> Self:
        """This write as one of ``instance``, whose ``state`` is as it was when the item was made from it."""
        self.repository, self.instance = repository, instance
        if state is not None:
            state.puts += self.kind == "put"
            self.basis, self.number = _Basis(state), state.puts
            self.basis.item = self.item
            if self.kind == "delete":
                self.left = repository.schema.leaves(instance, state)
        return self

    @property
    def request(self) -> tuple[str, str, dict[str, Any]]:
        return self.table, self.kind, self.item

    def is_of_its_instance(self) -> bool:
        """Whether the instance still has the key it was queued with: it may be reused for another item."""
        try:
            return self.identity == stored_identity(self.repository._target_key(self.instance))
        except Exception:  # noqa: BLE001 - no key, or not the one of the item it was loaded from
            return self._makes_its_key()

    def _makes_its_key(self) -> bool:
        """Whether the instance has no key yet, and gets it from this put: one made of ``created_at()``.

        Each put of such an instance is another item until then, and the instance is the last one's.
        """
        schema = self.repository.schema
        state = schema.state(self.instance)
        if self.kind != "put" or state is None or state.stored is not None or state.puts != self.number:
            return False
        values = schema.values(self.instance)
        given = {name: self.values[name] for name, held in self.held.items() if held is None and not values.get(name)}
        try:
            return bool(given) and self.identity == stored_identity(schema._key_from_values({**values, **given}))
        except Exception:  # noqa: BLE001 - no key all the same
            return False

    def refuse_behind(self) -> None:
        """Refuses a put whose instance fell behind its item since, as :meth:`BatchWriter.put` does.

        Raises:
            ConditionalCheckFailedError: A write of the instance was applied, and this one would undo it.
        """
        state = self.repository.schema.state(self.instance) if self.instance is not None else None
        if self.kind == "put" and state is not None and state.behind and self.is_of_its_instance():
            self.repository._refuse_partial(self.instance, "put()")

    def is_replaced(self) -> bool:
        """Whether a write of the instance itself that was made after this put was answered: this would undo it."""
        state = self.repository.schema.state(self.instance) if self.instance is not None else None
        if self.kind != "put" or state is None or state.newest is None or state.newest[0] < self.number:
            return False
        if self.repository._elsewhere(state):  # it was written to another table
            return False
        return self.identity == stored_identity(self.repository.schema.key_values(state.newest[1]))

    def doubt(self) -> None:
        """Notes on the instance that this put may have been applied, if it is still this item's."""
        if self.kind == "put" and self.instance is not None and self.is_of_its_instance():
            note_loose(self.repository.schema.state(self.instance), self.basis)

    def undo_hooks(self) -> None:
        """Puts back what the hooks of a put that is given up changed in the instance, if it is still this item's."""
        if self.hooked is None:
            return
        self.hooked.failed = True  # else, the instance is another item's now: with the last put of it that is given up
        if self.is_of_its_instance():
            self.hooked.undo(self.repository.schema, self.instance)

    def finish(self) -> None:
        """Makes the instance what the write left, if it is still this item's.

        What the application assigned since it was queued stays, as a change that is not saved yet.
        """
        if not self.is_of_its_instance():
            return
        repository, instance = self.repository, self.instance
        schema = repository.schema
        state = schema.state(instance)
        before: _Flushed | None = state.flushed if state is not None else None
        values = dict(self.values)
        earlier = before.values if before is not None else {}
        # An instance that was read, or written in another way, keeps its key.
        stored = state.stored if state is not None else None
        reusable = stored is None or (before is not None and before.reusable and stored is before.item)
        for name, held in self.held.items():
            value = schema.adapter.get(instance, name)
            if value is not held and value != held and value is not earlier.get(name, MISSING):
                del values[name]
        if state is not None:
            state.note_write(self.item, self.number - (self.kind == "put"))  # the puts before it are older
        if self.kind == "put":
            repository._apply(instance, values, self.item, self.basis)
        else:
            repository._apply(instance, values, None, left=self.left)
        if state is not None:
            # With what earlier flushes gave it: only the first one of an item sets created_at.
            state.flushed = _Flushed(state.stored, {**earlier, **values}, reusable=reusable)

    def written(self) -> Any:
        """The instance that an ``after_*`` hook is given: one of the item written, if the instance was reused since."""
        if self.is_of_its_instance():
            return self.instance
        if self.kind == "delete":
            if self.was is not None:
                self.repository._apply(self.was, {}, None)
            return self.was or self.instance
        return self.repository.schema._decode(self.item, dict(self.item), self.repository)


class _Flushed:
    """What a flush made of an instance (``ModelState.flushed``)."""

    __slots__ = ("item", "reusable", "values")

    def __init__(self, item: dict[str, Any] | None, values: dict[str, Any], *, reusable: bool) -> None:
        self.item = item  # the state's stored item then
        self.values = values
        self.reusable = reusable  # whether only batch writers wrote it, so that it may be put for another item


def _is_reused(repository: Repository[Any], instance: Any, flushed: _Flushed) -> bool:
    """Whether the key of an instance changed since a flush wrote its item."""
    schema = repository.schema
    try:
        return flushed.item is None or schema.addresses(flushed.item, schema.key_of(instance)) is None
    except Exception:  # noqa: BLE001 - without a key yet, which a before_save hook may make
        return True


def _start_over(repository: Repository[Any], instance: Any) -> dict[str, Any] | None:
    """Makes an instance that a flush wrote, and whose key changed since, a new one: it is reused for another item.

    It keeps the application's values; the times and the version of the item it held go, and are returned. An
    instance that was read, or written in another way, is left as it is: DynamoDB cannot change its key, and the put
    says so.
    """
    schema = repository.schema
    state = schema.state(instance)
    flushed: _Flushed | None = state.flushed if state is not None else None
    if state is None or state.stored is None or flushed is None or not flushed.reusable:
        return None
    if state.stored is not flushed.item or state.behind or not _is_reused(repository, instance, flushed):
        return None
    state.stored = None
    given: dict[str, Any] = {}
    for name in schema._automatic:
        value = schema.adapter.get(instance, name)
        if value is not None and value is flushed.values.get(name):
            given[name] = value
            schema.adapter.set(instance, name, None)
    return given


def _go_on(repository: Repository[Any], instance: Any, given: dict[str, Any]) -> None:
    """Undoes :func:`_start_over`, if a ``before_save`` hook gave the instance the key of its former item again."""
    schema = repository.schema
    state = schema.state(instance)
    if state is None or state.stored is not None or _is_reused(repository, instance, state.flushed):
        return
    state.stored = state.flushed.item
    for name, value in given.items():
        if schema.adapter.get(instance, name) is None:
            schema.adapter.set(instance, name, value)


class BatchWriter:
    """Buffers writes and sends them with managed batches.

    Flushes when ``flush_size`` writes are buffered and when the ``async with`` block ends
    without an exception; a block that raises leaves what is queued in the writer.
    """

    def __init__(self, client: Client, *, flush_size: int = 100) -> None:
        if flush_size < 1:
            raise ValueError(f"flush_size must be at least 1, got {flush_size}")
        self.client = client
        self.flush_size = flush_size
        self._pending: dict[_Slot, _Write] = {}
        self._anonymous = itertools.count()
        # The number of the last write queued for each slot that is queued or being flushed: a
        # flush that fails puts back only the writes nothing newer replaced since (another task's
        # put of the same key, flushed meanwhile, must not be overwritten by the older one).
        self._queued: dict[_Slot, int] = {}
        self._numbers = itertools.count()
        # The slots a flush is sending, with the event it sets when its request returned: a flush
        # of the same slot waits for it, so that an older write resent later (unprocessed, or
        # retried) does not overwrite a newer one.
        self._sending: dict[_Slot, asyncio.Event] = {}
        # Set when an ``async with`` block raised: no automatic flush until flush() or the next block.
        self._aborted = False
        self._repositories: dict[type[Any], Repository[Any]] = {}
        self.written: int = 0

    def __len__(self) -> int:
        return len(self._pending)

    def _repository(self, model: type[Any], target: Any = None) -> Repository[Any]:
        """The repository that writes ``target``: the one it is bound to, if it uses this client.

        Raises:
            TypeError: The model has unique attributes.
        """
        repository = self._repositories.get(model)
        if repository is None:
            repository = self.client.model(model)
            if repository.schema.unique_fields:
                raise TypeError(
                    f"{model.__name__} has unique attributes; batch writes cannot maintain them "
                    "(Repository.delete_many() deletes many items with their guard items)"
                )
            self._repositories[model] = repository
        return bound_repository(target, model, self.client) or repository

    async def _queue(self, write: _Write) -> None:
        slot = (write.table, write.identity)
        replaced = self._pending.pop(slot, None)
        if replaced is not None:
            replaced.undo_hooks()  # once the newer put is given up too, if it is one of the same instance
        self._pending[slot] = write
        self._queued[slot] = next(self._numbers)
        if len(self._pending) >= self.flush_size and not self._aborted:
            await self.flush()

    @staticmethod
    def _identity(key: Mapping[str, Any]) -> Any:
        return request_identity(dict(key))

    async def put(self, item: Model | PydanticModel) -> None:
        """Queues a model instance, as it is now: its ``before_save`` hooks run, and it is validated and encoded.

        What changes in the instance afterwards is not written, and stays an unsaved change of it. So one
        instance can be put for several items::

            async with client.batch_writer() as batch:
                for seq in range(100):
                    event.seq = seq
                    await batch.put(event)

        A queued put is left out when a ``save()``, ``put()``, ``update()`` or ``delete()`` of the same instance,
        made after it, was answered: it is older. A write in any other way does not hold it back, as batch writes
        have no conditions.

        Raises:
            ItemTooLargeError: The item is over DynamoDB's 400 KB limit.
            ValidationError: The item is invalid. What was queued before stays queued.
            UnprocessedItemsError: The writer was full, and its flush failed (see :meth:`flush`).
            ValueError: The instance was read, or written other than by a batch writer, and its key changed since.
        """
        model = type(item)
        repository = self._repository(model, item)
        repository._refuse_partial(item, "put()")
        given = _start_over(repository, item)
        hooked: _Hooked | None = None
        if self.client.hooks.has("before_save", model):
            hooked = await repository._run_before_save(item, "batch_put")
            if given is None:  # a hook may make the key
                _start_over(repository, item)
            else:
                _go_on(repository, item, given)
            if (state := repository.schema.state(item)) is not None:
                hooked.stored = state.stored
        schema = repository.schema
        try:
            prepared, values, _ = repository._prepare(item, "batch")
        except BaseException:
            if hooked is not None:
                hooked.undo(schema, item)
            raise
        write = _Write(repository.table_name, "put", prepared, self._identity(schema.key_values(prepared)))
        write.values = values
        write.held = {name: schema.adapter.get(item, name) for name in schema._assignable if name in values}
        write.of(repository, item, schema.state(item))
        if write.basis is not None:
            write.basis.hooked = hooked
            write.basis.called = hooked.called if hooked is not None else None
        write.hooked = hooked
        await self._queue(write)

    @overload
    async def delete(self, target: Model | PydanticModel) -> None: ...
    @overload
    async def delete(self, target: object, *, model: type[Model | PydanticModel]) -> None: ...
    @overload
    async def delete(self, target: KeyValue[Any] | tuple[KeyValue[Any], ...]) -> None: ...
    async def delete(self, target: Any, *, model: type[Any] | None = None) -> None:
        """Queues a delete by instance, by key values (``User.user_id.eq("u1")``), or by another key with ``model=``.

        Keys are given as ``Repository.delete()`` takes them. The ``before_delete`` hooks of an instance run now.
        """
        resolved = model or key_model(target) or type(target)
        repository = self._repository(resolved, target)
        key = repository._write_key(target)
        write = _Write(repository.table_name, "delete", key, self._identity(key))
        if isinstance(target, resolved):
            hooks = self.client.hooks
            if hooks.has("before_delete", resolved):
                await hooks.run("before_delete", target, repository._context("batch_delete"))
            if hooks.has("after_delete", resolved):
                write.was = copy.copy(target)
            write.of(repository, target, repository.schema.state(target))
        await self._queue(write)

    async def put_item(self, table: str, item: Mapping[str, Any], *, key: Mapping[str, Any] | None = None) -> None:
        """Queues a raw item for a table (logical name), as it is now. Give its ``key`` to de-duplicate.

        Without it, a second write of the same key fails the flush: DynamoDB refuses both in one
        request, and a flush of more than 25 writes raises ``ValidationError`` before anything is
        sent, dropping the second one (it looks up the table's key attributes once, with
        ``DescribeTable``; without permission for that, either write may win).
        """
        physical = self.client.table_name(table)
        check_item_size(item, f"an item of {table}")
        identity = self._identity(key) if key is not None else f"#{next(self._anonymous)}"
        await self._queue(_Write(physical, "put", _unshared(dict(item)), identity))

    async def delete_item(self, table: str, key: Mapping[str, Any]) -> None:
        """Queues a raw delete."""
        physical = self.client.table_name(table)
        await self._queue(_Write(physical, "delete", dict(key), self._identity(key)))

    async def flush(self) -> None:
        """Writes everything queued.

        Raises:
            UnprocessedItemsError: Some writes were not made (``.unprocessed``): still unprocessed
                after every retry round, or their request failed (``.error``). The others were
                made; the writes it reports are no longer queued.
        """
        self._aborted = False  # an explicit flush() resumes flushing at flush_size after a block raised
        pending, self._pending = dict(self._pending), {}
        if not pending:
            return
        taken = {slot: self._queued[slot] for slot in pending}
        try:
            await self._flush(pending, taken)
        finally:
            self._forget(taken)

    async def _flush(self, pending: dict[_Slot, _Write], taken: dict[_Slot, int]) -> None:
        failed: _Slot | None = None
        try:
            if any(isinstance(identity, str) for _, identity in pending):  # raw items queued without their key
                repeated = await self.client._repeated_key([write.request for write in pending.values()])
                if repeated is not None:
                    first, second = repeated
                    failed = list(pending)[second]
                    raise validation_error(  # noqa: TRY301 - handled as any write refused before the request
                        f"write {second} of the flush has the same key as write {first} (a put_item() without key= is "
                        "not de-duplicated, and DynamoDB makes a batch's writes in no set order): give put_item() the "
                        "item's key=, and the last write wins (nothing was written)"
                    )
            live = await self._wait_for_earlier(list(pending), taken)
            writes: dict[_Slot, _Write] = {}  # without those that newer ones replaced
            for slot, write in pending.items():
                if slot in live:
                    failed = slot
                    write.refuse_behind()
                    if not write.is_replaced():
                        writes[slot] = write
        except BaseException as error:
            # Nothing was sent: the writes stay queued, but for the one that the exception reports.
            self._requeue(pending, taken, without=failed if isinstance(error, Exception) else None)
            if failed is not None and isinstance(error, Exception):
                pending[failed].undo_hooks()
            raise
        if not writes:
            return
        requests = [write.request for write in writes.values()]
        sent = asyncio.Event()
        for slot in writes:
            self._sending[slot] = sent
        try:
            output = await self.client.call("batch_write", "BatchWriteItem", requests=requests)
        except BaseException:
            # The call itself failed (cancelled, or refused before anything was sent): batch
            # writes are unconditional, so sending them again (the next flush) is safe.
            self._requeue(pending, taken)
            for write in writes.values():
                write.doubt()
            raise
        finally:
            # Before the after_* hooks, which may flush this writer again.
            for slot in writes:
                if self._sending.get(slot) is sent:
                    del self._sending[slot]
            sent.set()
        unprocessed = output["unprocessed"]
        self.written += len(requests) - len(unprocessed)
        done = [write for write in writes.values() if write.instance is not None]
        if unprocessed:
            left = {(table, kind, stored_identity(item)) for table, kind, item in unprocessed}
            of_instances, done = done, []
            for write in of_instances:
                if (write.table, write.kind, stored_identity(write.item)) in left:
                    write.doubt()  # a request that failed may have been applied
                    write.undo_hooks()
                else:
                    done.append(write)
        for write in done:
            write.finish()
        errors: list[Exception] = []
        hooks = self.client.hooks
        for write in done:  # every instance is final before the first hook runs
            point, operation = ("after_save", "batch_put") if write.kind == "put" else ("after_delete", "batch_delete")
            if hooks.has(point, type(write.instance)):
                try:
                    await write.repository._run_after(point, write.written(), operation)
                except Exception as error:  # noqa: BLE001 - raised once every hook ran
                    errors.append(error)
        if unprocessed:
            error = unprocessed_items_error("writes", [(kind, item) for _, kind, item in unprocessed], output)
            if errors:
                raise error from errors[0]
            raise error
        if errors:
            raise errors[0]

    async def _wait_for_earlier(self, slots: list[_Slot], taken: dict[_Slot, int]) -> set[_Slot]:
        """Waits until no earlier flush is sending these slots; returns the ones still to write.

        A slot queued again since this flush took it is left out: the newer write replaced it
        (and is queued, being sent, or written). A flush that is sending a slot this one still
        writes is earlier (else this write would have been replaced), so waiting for it keeps
        the order in which the writes were queued.
        """
        while True:
            live = {slot for slot in slots if self._queued.get(slot) == taken[slot]}
            busy = next((self._sending[slot] for slot in live if slot in self._sending), None)
            if busy is None:
                return live
            await busy.wait()

    def _requeue(
        self,
        pending: dict[_Slot, _Write],
        taken: dict[_Slot, int],
        without: tuple[str, Any] | None = None,
    ) -> None:
        """Puts writes that were not made back in front of the ones queued since.

        A write of a slot that was queued again since (and is queued still, or was flushed
        meanwhile by another task) is not put back: the newer write replaced it.
        """
        restored = {
            slot: entry
            for slot, entry in pending.items()
            if slot != without and self._queued.get(slot) == taken[slot] and slot not in self._pending
        }
        restored.update(self._pending)
        self._pending = restored

    def _forget(self, taken: dict[_Slot, int]) -> None:
        """Drops the numbers of the flushed writes that are not queued (again): they are done."""
        for slot, number in taken.items():
            if slot not in self._pending and self._queued.get(slot) == number:
                del self._queued[slot]

    async def __aenter__(self) -> Self:
        self._aborted = False
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        if exc_type is None:
            await self.flush()
        else:
            self._aborted = True
