"""Deleting many items with their guard items: the transactions of :meth:`dynamoxy.Repository.delete_many`.

A few workers take *packs* from one planner: the deletes (each planned as ``delete()`` plans it) that fit into
one transaction of 100 operations. DynamoDB's other limit, 4 MB, counts what a request holds, for a delete its key and
its condition (docs/parity), so that 100 of them never reach it.

DynamoDB cancels a pack as a whole and says which operations were the reason. Those items leave the pack, and the rest
is sent again: each refusal makes the pack smaller, so it ends. An item that left is either known to be stale, which is
its answer, or is deleted alone, by the code of ``delete()``, which reads it again or settles an earlier write.

What fails for every item (throttling after the retries, the network, permissions) stops the call: no other request
is sent, and the report says which items were not tried (ADR 0062).
"""

from __future__ import annotations

import asyncio
from collections import Counter, deque
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Any

from dynamoxy._utils import MISSING, stored_identity
from dynamoxy.client import renewed_deadline
from dynamoxy.errors import (
    ConditionalCheckFailedError,
    DynamoxyError,
    FailedDelete,
    ItemDecodeError,
    ItemsNotDeletedError,
    ReplicatedWriteConflictError,
    TransactionCanceledError,
    TransactionConflictError,
    UniqueConstraintError,
    VersionConflictError,
    WriteOutcomeUnknownError,
    cancellation_reasons,
)

if TYPE_CHECKING:
    from collections.abc import Iterable, Sequence

    from dynamoxy.repository import Repository, _WritePlan
    from dynamoxy.schema import ModelState, _Left

__all__ = ["DeleteMany"]

#: The most operations of a transaction, and keys of a ``BatchGetItem``.
_MAX_OPERATIONS: int = 100

#: Reasons of a canceled transaction that are about the item of the operation, not about the table or the caller.
_ITEM_REASONS = frozenset({"None", "ConditionalCheckFailed", "TransactionConflict", "ValidationError"})


@dataclass(eq=False, slots=True)
class _Job:
    """One item to delete."""

    target: Any
    key: dict[str, Any]
    identity: Any
    instance: Any  # the target, when it is an instance
    state: ModelState | None
    known: list[_WritePlan]  # the instance's pending writes as the call began
    left: _Left | None  # what the instance held then
    #: More instances of the same item, and what they held then.
    others: list[tuple[Any, _Left | None]] = field(default_factory=list)
    write: _WritePlan | None = None
    deleted: bool = False
    error: Exception | None = None

    @property
    def pending(self) -> list[_WritePlan]:
        return list(self.state.pending or ()) if self.state is not None else []

    @property
    def earlier(self) -> _WritePlan | None:
        """The instance's earlier delete whose outcome its caller was not told, if any (ADR 0044)."""
        return next((write for write in reversed(self.pending) if write.mode == "delete"), None)


class DeleteMany:
    """One call of :meth:`dynamoxy.Repository.delete_many`."""

    def __init__(self, repository: Repository[Any], targets: Iterable[Any], concurrency: int) -> None:
        self._repository = repository
        self._concurrency = concurrency
        jobs: dict[Any, _Job] = {}
        for target in targets:  # every key is checked before any request
            instance = repository._own(target)
            key = repository._write_key(target)
            identity = repository.schema._key_identity(key)
            known = jobs.get(identity)
            if known is None:
                state = repository.schema.state(instance) if instance is not None else None
                jobs[identity] = _Job(
                    target,
                    key,
                    identity,
                    instance,
                    state,
                    list(state.pending or ()) if state else [],
                    repository._leaves(target),
                )
            elif instance is not None and instance is not known.instance:
                known.others.append((instance, repository._leaves(instance)))
        self._jobs = list(jobs.values())
        self._waiting = deque(self._jobs)
        self._planned: deque[_Job] = deque()
        self._planning = asyncio.Lock()
        self._claimed: set[Any] = set()  # the guard items that a planned delete deletes
        self._last: list[_Job] = []  # deleted alone once the others are, as they share a guard item with one
        self._stopped: Exception | None = None  # what no other item would survive either
        self._hook_errors: list[Exception] = []

    async def run(self) -> int:
        """Deletes the items; returns how many.

        Raises:
            ItemsNotDeletedError: Some were not.
            Exception: The first ``after_delete`` hook that failed, when every item was deleted.
        """
        workers = [
            asyncio.get_running_loop().create_task(self._work()) for _ in range(min(self._concurrency, len(self._jobs)))
        ]
        try:
            try:
                await asyncio.gather(*workers)
            finally:  # cancelled: so are the workers
                for worker in workers:
                    worker.cancel()
                await asyncio.gather(*workers, return_exceptions=True)
            await self._sharers()
            self._report()
        except BaseException:
            self._keep_deleted()
            raise
        return len(self._jobs)

    async def _sharers(self) -> None:
        """Deletes the items that share a guard item with another, one by one.

        One that does not own it is refused until the owner is gone, which may come after it: those refused are tried
        again for as long as others are deleted.
        """
        while self._last and self._stopped is None:
            jobs, self._last = self._last, []
            for job in jobs:
                await self._alone(job)
            if not any(job.deleted for job in jobs):
                return

    def _report(self) -> None:
        failed = tuple(FailedDelete(job.target, job.key, job.error) for job in self._jobs if not job.deleted)
        if failed:
            kinds = Counter(type(one.error).__name__ if one.error is not None else "not tried" for one in failed)
            why = ", ".join(f"{kind}: {count}" for kind, count in kinds.items())
            name = self._repository.model_class.__name__
            message = f"{len(failed)} of {len(self._jobs)} {name} items were not deleted ({why}; see .failed)"
            if self._stopped is not None:
                message += f"; the call stopped: {self._stopped}"
            deleted = len(self._jobs) - len(failed)
            error = ItemsNotDeletedError(message, failed=failed, deleted=deleted, error=self._stopped)
            cause = self._hook_errors[0] if self._hook_errors else self._stopped
            raise error from cause
        if self._hook_errors:
            raise self._hook_errors[0]

    def _keep_deleted(self) -> None:
        """Lets the same call again, with the same instances, find that this one deleted them (ADR 0044).

        A deleted instance's version would otherwise say that another writer deleted its item. An ``after_delete``
        hook that ran does not run again.
        """
        from dynamoxy.repository import _and_pending

        for job in self._jobs:
            if job.deleted and job.state is not None and job.write is not None:
                job.state.pending = _and_pending(job.pending, job.write)

    # ---- planning -----------------------------------------------------------------------------

    async def _work(self) -> None:
        while self._stopped is None:
            async with self._planning:
                pack = await self._pack()
            if not pack:
                return
            await self._send(pack)

    async def _pack(self) -> list[_Job]:
        """The next deletes that fit into one transaction (none: every item was planned, or the call stopped)."""
        pack: list[_Job] = []
        size = 0
        while self._stopped is None:
            if not self._planned:
                if not self._waiting:
                    break
                window = [self._waiting.popleft() for _ in range(min(_MAX_OPERATIONS, len(self._waiting)))]
                await self._plan(window)
                continue
            write = self._planned[0].write
            assert write is not None
            size += len(write.plan.operations)
            if pack and size > _MAX_OPERATIONS:
                break
            pack.append(self._planned.popleft())
        return pack

    async def _plan(self, window: list[_Job]) -> None:
        """Plans the deletes of up to 100 items, with one read of those that were not loaded."""
        repository = self._repository
        hooks = repository.client.hooks
        ready: list[_Job] = []
        for job in window:
            if job.instance is not None and hooks.has("before_delete", type(job.instance)):
                try:
                    await repository._run_before_delete(job.instance, "delete", job.left)
                except Exception as error:  # noqa: BLE001 - the hook refuses this item: reported
                    job.error = error
                    continue
            ready.append(job)
        read: dict[Any, dict[str, Any]] = {}
        unread: set[Any] = set()
        if repository.schema.unique_fields:  # after the hooks, which may write
            unread = {job.identity for job in ready if job.instance is None or repository._stored(job.instance) is None}
            keys = [job.key for job in ready if job.identity in unread]
            try:
                read = await repository._get_many(keys)
            except Exception as error:  # noqa: BLE001 - nothing was deleted: the call stops, and reports it
                self._stopped = error
                return
        for job in ready:
            item = read.get(job.identity)
            if job.identity in unread:
                if item is None and job.earlier is not None:
                    await self._settled(job, job.earlier)
                    continue
                if item is not None and repository._not_own(item):
                    job.error = repository._not_found(job.key, item, "does not exist")
                    continue
            try:
                # One that was not read, as its instance was loaded, may be so no more: another task wrote it meanwhile.
                found = item if job.identity in unread else MISSING
                job.write = await repository._plan_delete(
                    job.target, None, standalone=True, hooked=True, found=found, left=job.left
                )
            except Exception as error:  # noqa: BLE001 - a hook changed the instance's key, say
                job.error = error
                continue
            if not job.write.plan.operations:  # nothing is stored under the key
                await self._written([job])
            elif self._claims(job.write):
                self._planned.append(job)
            else:
                self._last.append(job)

    def _claims(self, write: _WritePlan) -> bool:
        """Whether no other planned delete writes the guard items of ``write``.

        Two items hold one unique value only when the stored data breaks the constraint. DynamoDB takes one operation
        per item in a transaction, and cancels one of two transactions that write one item at the same time.
        """
        guards = {stored_identity(operation["key"]) for operation in write.plan.operations[1:]}
        if guards & self._claimed:
            return False
        self._claimed |= guards
        return True

    # ---- sending ------------------------------------------------------------------------------

    async def _send(self, pack: list[_Job]) -> None:
        """Deletes the items of ``pack`` together, without those that DynamoDB refuses, and then these alone."""
        repository = self._repository
        aside: list[_Job] = []
        while len(pack) > 1 and self._stopped is None:
            owners = [(job, write, explain) for job, write in _writes(pack) for explain in write.plan.explain]
            try:
                await repository.client.call(
                    "transact_write_items",
                    "TransactWriteItems",
                    table=repository.table_name,
                    model=repository.model_class,
                    transact_items=[operation for _, write in _writes(pack) for operation in write.plan.operations],
                )
            except TransactionCanceledError as error:
                pack = await self._refused(pack, owners, error, aside)
            except WriteOutcomeUnknownError as error:
                await self._unknown(pack, error)
                return
            except DynamoxyError as error:  # an answer, or nothing was sent: nothing was deleted
                self._stop(pack, error)
                return
            except BaseException as error:
                for job, write in _writes(pack):  # cut once it may have been sent: the next delete tells
                    repository._keep_pending(job.state, write, error, kept=True)
                if not isinstance(error, Exception):
                    raise
                self._stop(pack, error)
                return
            else:
                await self._written(pack)
                pack = []
        for job in (*pack, *aside):
            if self._stopped is not None:
                return
            await self._alone(job)

    async def _refused(
        self,
        pack: list[_Job],
        owners: Sequence[tuple[_Job, _WritePlan, Any]],
        error: TransactionCanceledError,
        aside: list[_Job],
    ) -> list[_Job]:
        """What is left of a pack that DynamoDB canceled: nothing of it was deleted.

        The items it named are reported, or put ``aside`` to be deleted alone.
        """
        repository = self._repository
        reasons = [(reason, *owners[reason.index]) for reason in cancellation_reasons(error) if reason.code != "None"]
        named = [entry for entry in reasons if entry[0].code == "ConditionalCheckFailed"]
        left: set[int] = set()
        for reason, job, write, explain in named:
            if id(job) in left:
                continue  # its first reason, its item's, says most
            left.add(id(job))
            earlier = job.earlier
            if earlier is not None and explain[0] == "item" and reason.item is None:
                await self._settled(job, earlier)
                continue
            specific = repository.explain_failure(explain, reason.item, write, error)
            job.error = specific if specific is not None else error
            if isinstance(specific, UniqueConstraintError):
                self._last.append(job)  # the guard's owner may be deleted by then
            elif not (isinstance(specific, VersionConflictError) and not job.pending):
                if not job.pending:
                    job.write = None  # the item changed: read it again
                aside.append(job)
        if not left:
            # Another reason, for which the client sent it again already: the items named are not sent with others.
            if not reasons or any(reason.code not in _ITEM_REASONS for reason, *_ in reasons):
                self._stop(pack, error)
                return []
            for reason, job, _, _ in reasons:
                if id(job) not in left:
                    left.add(id(job))
                    job.error = error
                    if reason.code == "TransactionConflict":
                        aside.append(job)
        return [job for job in pack if id(job) not in left]

    async def _unknown(self, pack: list[_Job], error: WriteOutcomeUnknownError) -> None:
        """Settles a pack that may have been deleted by reading its items.

        An item that is gone is deleted, whoever did it, when that is all that was asked for (ADR 0036). With a version
        the item might have changed before another writer deleted it: that stays unknown, as for ``delete()``, and so
        does an item that is stored, as the request may still be on its way.
        """
        repository = self._repository
        try:
            with renewed_deadline():
                found = await repository._get_many([job.key for job in pack])
        except DynamoxyError:
            gone: list[_Job] = []  # the outcome is what matters; the read changes nothing
        except BaseException as cut:
            for job, write in _writes(pack):
                repository._keep_pending(job.state, write, cut, kept=True)
            raise
        else:
            gone = [job for job, write in _writes(pack) if write.unconditional and job.identity not in found]
        unknown = [job for job in pack if job not in gone]
        for job, write in _writes(unknown):
            repository._keep_pending(job.state, write, error, kept=True)
        if unknown:
            self._stop(unknown, error)
        if gone:
            repository._emit_settled("delete")
            await self._written(gone)

    async def _alone(self, job: _Job) -> None:
        """Deletes one item as ``delete()`` does: planned again when it changed, settling an earlier write.

        One whose guard item another item owns is tried again after the others: the owner may be deleted by then.
        """
        if self._stopped is not None:
            return
        repository = self._repository
        try:
            if job.write is None:
                job.write = await repository._plan_delete(job.target, None, fresh=True, standalone=True, left=job.left)
            await repository._delete(job.target, None, planned=job.write)
        except ConditionalCheckFailedError as error:
            if error.item is None and job.earlier is not None:
                await self._settled(job, job.earlier)
            else:
                job.error = error
                if isinstance(error, UniqueConstraintError):
                    self._last.append(job)
        except Exception as error:  # noqa: BLE001 - reported
            job.error = error
            if not _of_the_item(error):
                self._stopped = error
        else:
            await self._applied([job])

    def _stop(self, pack: list[_Job], error: Exception) -> None:
        for job in pack:
            job.error = error
        if self._stopped is None:
            self._stopped = error

    # ---- what was deleted -----------------------------------------------------------------------

    async def _written(self, jobs: list[_Job]) -> None:
        """Makes the instances of a pack that was applied what ``delete()`` makes them, and runs their hooks."""
        from dynamoxy.repository import _end_pending

        for job, write in _writes(jobs):
            if job.state is not None:
                _end_pending(job.state, job.known, deleted=True)
            await write.apply(None)
        await self._applied(jobs)

    async def _settled(self, job: _Job, earlier: _WritePlan) -> None:
        """Ends the delete of an instance whose earlier delete was applied: the item is gone (ADR 0044)."""
        from dynamoxy.repository import _end_pending

        assert job.state is not None
        job.write = earlier
        _end_pending(job.state, job.known, deleted=True)
        self._repository._emit_settled("delete")
        earlier.puts, earlier.left = job.state.puts, job.left
        await earlier.apply(None)
        await self._applied([job])

    async def _applied(self, jobs: list[_Job]) -> None:
        """Counts items as deleted, then runs the ``after_delete`` hooks: every one, also after one that failed."""
        for job in jobs:
            job.deleted, job.error = True, None
            for other, left in job.others:
                state = self._repository.schema.state(other)
                if state is not None:
                    state.note_write(job.key, state.puts)
                self._repository._apply(other, {}, None, left=left)
        for _, write in _writes(jobs):
            after, write.after = write.after, None  # once, also when the call is made again
            if after is None:
                continue
            try:
                await after()
            except Exception as error:  # noqa: BLE001 - raised once every item was handled
                self._hook_errors.append(error)
            except BaseException:
                write.after = after  # cut: it runs again
                raise


def _writes(jobs: Iterable[_Job]) -> list[tuple[_Job, _WritePlan]]:
    return [(job, job.write) for job in jobs if job.write is not None]


def _of_the_item(error: Exception) -> bool:
    """Whether what a delete raised is about its item: the deletes of other items may succeed."""
    if isinstance(error, TransactionCanceledError):
        return all(reason.code in _ITEM_REASONS for reason in cancellation_reasons(error))
    return isinstance(
        error,
        ConditionalCheckFailedError | TransactionConflictError | ReplicatedWriteConflictError | ItemDecodeError,
    )
