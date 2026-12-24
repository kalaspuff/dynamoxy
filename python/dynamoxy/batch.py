"""Batch writes: many puts and deletes with ``BatchWriteItem`` (25 per request, parallel).

::

    async with client.batch_writer() as batch:
        for user in users:
            await batch.put(user)  # flushes every `flush_size` writes
        await batch.delete(old_user)
        await batch.put_item("events", {"pk": "e1", "sk": 1})

Batches are not atomic and have no conditions. Requests for the same key are de-duplicated
(the last one wins). Unprocessed items, and the items of a request that failed with a retryable
error, are resent with backoff; whatever remains after every round, or after a request failed
with an error that is not retried or a clock skew error (which stops the flush), is raised as
:class:`dynamoxy.UnprocessedItemsError` (``.unprocessed``, the request's error in ``.error``),
and only the writes that were made update their instances and run ``after_*`` hooks. A flush
that fails before anything is sent (a ``before_*`` hook or a validation raised) keeps the
writes queued: nothing is dropped. When the ``async with`` block raises (also with the error of
such a flush), the writer writes nothing more, as a transaction: what is queued stays in it
(``len(batch)``), also what other tasks queue afterwards (no automatic flush), and
``await batch.flush()`` writes it. Flushes of one writer by several tasks keep the last write of
a key: a flush waits for an earlier one that is still sending the same key (resending
unprocessed items), and leaves out a write that a newer one replaced. Models with unique
attributes cannot be written in batches.
"""

from __future__ import annotations

import asyncio
import contextlib
import itertools
from typing import TYPE_CHECKING, Any, Self, overload

from dynamoxy._utils import MISSING, request_identity, stored_identity
from dynamoxy.errors import check_item_size, unprocessed_items_error, validation_error
from dynamoxy.schema import bound_repository, key_model

if TYPE_CHECKING:
    from collections.abc import Mapping
    from types import TracebackType

    from dynamoxy._pydantic import PydanticModel
    from dynamoxy.client import Client
    from dynamoxy.expressions import KeyValue
    from dynamoxy.models import Model
    from dynamoxy.repository import Repository
    from dynamoxy.schema import HookPoint

__all__ = ["BatchWriter"]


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
        self._pending: dict[tuple[str, Any], tuple[str, str, dict[str, Any], Any]] = {}
        self._anonymous = itertools.count()
        # The number of the last write queued for each slot that is queued or being flushed: a
        # flush that fails puts back only the writes nothing newer replaced since (another task's
        # put of the same key, flushed meanwhile, must not be overwritten by the older one).
        self._queued: dict[tuple[str, Any], int] = {}
        self._numbers = itertools.count()
        # The slots a flush is sending, with the event it sets when its request returned: a flush
        # of the same slot waits for it, so that an older write resent later (unprocessed, or
        # retried) does not overwrite a newer one.
        self._sending: dict[tuple[str, Any], asyncio.Event] = {}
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

    async def _queue(self, table: str, kind: str, item: dict[str, Any], identity: Any, instance: Any = None) -> None:
        self._pending.pop((table, identity), None)
        self._pending[(table, identity)] = (table, kind, item, instance)
        self._queued[(table, identity)] = next(self._numbers)
        if len(self._pending) >= self.flush_size and not self._aborted:
            await self.flush()

    @staticmethod
    def _identity(key: Mapping[str, Any]) -> Any:
        return request_identity(dict(key))

    async def put(self, item: Model | PydanticModel) -> None:
        """Queues a model instance (validated now; hooks run at flush).

        The flush writes the instance as it is then: queue a new instance, or a ``copy()``, for each item. One
        whose key changed since it was queued stops the flush with a ``ValidationError``.

        Raises:
            ItemTooLargeError: The item is over DynamoDB's 400 KB limit (models without a
                ``before_save`` hook; for others the flush that runs the hook raises it, naming the
                model, and keeps the other writes queued).
        """
        repository = self._repository(type(item), item)
        repository._refuse_partial(item, "put()")
        if self.client.hooks.has("before_save", type(item)):
            # The hook runs at flush and may change the item (move a large value out): the flush
            # checks its size then, and leaves the other writes queued.
            repository.schema.validate(item)
        else:
            repository._prepare(item, "batch")  # validates it, and refuses an item over the size limit
        key = repository._write_key(item)
        await self._queue(repository.table_name, "put", key, self._identity(key), item)

    @overload
    async def delete(self, target: Model | PydanticModel) -> None: ...
    @overload
    async def delete(self, target: object, *, model: type[Model | PydanticModel]) -> None: ...
    @overload
    async def delete(self, target: KeyValue[Any] | tuple[KeyValue[Any], ...]) -> None: ...
    async def delete(self, target: Any, *, model: type[Any] | None = None) -> None:
        """Queues a delete by instance, by key values (``User.user_id.eq("u1")``), or by another key with ``model=``.

        Keys are given as ``Repository.delete()`` takes them.
        """
        resolved = model or key_model(target) or type(target)
        repository = self._repository(resolved, target)
        key = repository._write_key(target)
        instance = target if isinstance(target, resolved) else None
        await self._queue(repository.table_name, "delete", key, self._identity(key), instance)

    async def put_item(self, table: str, item: Mapping[str, Any], *, key: Mapping[str, Any] | None = None) -> None:
        """Queues a raw item for a table (logical name). Give its ``key`` to de-duplicate.

        Without it, a second write of the same key fails the flush: DynamoDB refuses both in one
        request, and a flush of more than 25 writes raises ``ValidationError`` before anything is
        sent, dropping the second one (it looks up the table's key attributes once, with
        ``DescribeTable``; without permission for that, either write may win).
        """
        physical = self.client.table_name(table)
        check_item_size(item, f"an item of {table}")
        identity = self._identity(key) if key is not None else f"#{next(self._anonymous)}"
        await self._queue(physical, "put", dict(item), identity)

    async def delete_item(self, table: str, key: Mapping[str, Any]) -> None:
        """Queues a raw delete."""
        physical = self.client.table_name(table)
        await self._queue(physical, "delete", dict(key), self._identity(key))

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

    async def _flush(
        self, pending: dict[tuple[str, Any], tuple[str, str, dict[str, Any], Any]], taken: dict[tuple[str, Any], int]
    ) -> None:
        requests: list[tuple[str, str, dict[str, Any]]] = []
        slots: list[tuple[str, Any]] = []  # the slot of each request
        # (repository, instance, changes, stored item, hook, the request, its slot, the instance's reads)
        finalizers: list[
            tuple[Repository[Any], Any, dict[str, Any], dict[str, Any] | None, HookPoint, Any, tuple[str, Any], Any]
        ] = []
        hooks = self.client.hooks
        failed: tuple[str, Any] | None = None
        try:
            for slot, (table, kind, item, instance) in pending.items():
                failed = slot
                if instance is not None:
                    model = type(instance)
                    repository = self._repository(model, instance)
                    if kind == "put":
                        # It would take the place of the item it was queued as, without a word.
                        if self._identity(repository._write_key(instance)) != self._identity(item):
                            raise validation_error(  # noqa: TRY301 - handled as any write refused before the request
                                f"the key of an instance of {model.__name__} changed after put() queued it, "
                                "and a flush writes it as it is then: put() a new instance, or a copy(), for each item"
                            )
                        if hooks.has("before_save", model):
                            try:
                                await hooks.run("before_save", instance, repository._context("batch_put"))
                            finally:
                                # A flush that fails or is cut queues it again, with the key its hook may have made.
                                with contextlib.suppress(Exception):  # a key it cannot have is refused below
                                    pending[slot] = (table, kind, repository._write_key(instance), instance)
                        item, changes, _ = repository._prepare(instance, "batch")
                        request = (table, kind, item)
                        state = repository.schema.state(instance)
                        reads = state.reads if state is not None else None
                        finalizers.append((repository, instance, changes, item, "after_save", request, slot, reads))
                    else:
                        if hooks.has("before_delete", model):
                            await hooks.run("before_delete", instance, repository._context("batch_delete"))
                        finalizers.append(
                            (repository, instance, {}, None, "after_delete", (table, kind, item), slot, MISSING)
                        )
                requests.append((table, kind, item))
                slots.append(slot)
            if any(isinstance(identity, str) for _, identity in slots):  # raw items queued without their key
                failed = None  # a lookup that fails is no write's fault: all stay queued
                repeated = await self.client._repeated_key(requests)
                if repeated is not None:
                    first, second = repeated
                    failed = slots[second]
                    raise validation_error(  # noqa: TRY301 - handled as any write refused before the request
                        f"write {second} of the flush has the same key as write {first} (a put_item() without key= is "
                        "not de-duplicated, and DynamoDB makes a batch's writes in no set order): give put_item() the "
                        "item's key=, and the last write wins (nothing was written)"
                    )
        except Exception:
            # Nothing was sent: the other writes stay queued (the exception reports this one).
            self._requeue(pending, taken, without=failed)
            raise
        except BaseException:  # cancelled: nothing was sent
            self._requeue(pending, taken)
            raise
        try:
            live = await self._wait_for_earlier(slots, taken)
        except BaseException:  # cancelled while waiting: nothing was sent
            self._requeue(pending, taken)
            raise
        if len(live) < len(slots):  # leave out the writes newer ones replaced
            requests = [request for request, slot in zip(requests, slots, strict=True) if slot in live]
            finalizers = [entry for entry in finalizers if entry[6] in live]
        if not requests:
            return
        sent = asyncio.Event()
        for slot in live:
            self._sending[slot] = sent
        try:
            output = await self.client.call("batch_write", "BatchWriteItem", requests=requests)
        except BaseException:
            # The call itself failed (cancelled, or refused before anything was sent): batch
            # writes are unconditional, so sending them again (the next flush) is safe.
            self._requeue(pending, taken)
            raise
        finally:
            # Before the after_* hooks, which may flush this writer again.
            for slot in live:
                if self._sending.get(slot) is sent:
                    del self._sending[slot]
            sent.set()
        unprocessed = output["unprocessed"]
        self.written += len(requests) - len(unprocessed)
        left = {(table, kind, stored_identity(item)) for table, kind, item in unprocessed}
        done = [entry for entry in finalizers if (entry[5][0], entry[5][1], stored_identity(entry[5][2])) not in left]
        for repository, instance, changes, item, _, _, _, reads in done:
            repository._apply(instance, changes, item, planned_on=reads)
        errors: list[BaseException] = []
        for repository, instance, _, _, hook, *_ in done:
            if hooks.has(hook, type(instance)):  # every instance is final before the first hook runs
                operation = "batch_put" if hook == "after_save" else "batch_delete"
                try:
                    await hooks.run(hook, instance, repository._context(operation))
                except Exception as error:  # noqa: BLE001 - raised once every hook ran
                    errors.append(error)
        if unprocessed:
            error = unprocessed_items_error("writes", [(kind, item) for _, kind, item in unprocessed], output)
            if errors:
                raise error from errors[0]
            raise error
        if errors:
            raise errors[0]

    async def _wait_for_earlier(
        self, slots: list[tuple[str, Any]], taken: dict[tuple[str, Any], int]
    ) -> set[tuple[str, Any]]:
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
        pending: dict[tuple[str, Any], Any],
        taken: dict[tuple[str, Any], int],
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

    def _forget(self, taken: dict[tuple[str, Any], int]) -> None:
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
