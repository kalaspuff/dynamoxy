"""Transactions: several writes that succeed or fail together (``TransactWriteItems``).

::

    async with client.transaction() as tx:
        tx.create(order)
        tx.update(account, Account.balance.add(-order.total), condition=Account.balance >= order.total)
        tx.check(Inventory, Inventory.sku.eq("A1"), Inventory.stock > 0)
        tx.delete(cart)

The transaction commits when the block ends without an exception. Model writes behave exactly
like their repository counterparts (validation, hooks, versions, timestamps, unique guards). If
DynamoDB cancels the transaction, :class:`dynamoxy.TransactionCanceledError` is raised; its
``cancellation_reasons`` explain each operation, with a specific ``error``
(:class:`ItemAlreadyExistsError`, :class:`VersionConflictError`, :class:`UniqueConstraintError`,
...) where dynamoxy knows what the failed condition meant.

Limits: at most 100 operations (guard items of unique attributes count), 4 MB in total, one
operation per item. Transactions cost twice the capacity of the same writes.
"""

from __future__ import annotations

import asyncio
import uuid
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any, Never, Self, overload

from dynamoxy._utils import request_identity
from dynamoxy.client import renewed_deadline
from dynamoxy.errors import (
    CancellationReason,
    DynamoxyError,
    IdempotentParameterMismatchError,
    TransactionCanceledError,
    WriteOutcomeUnknownError,
    cancellation_reasons,
    condition_failed,
    item_too_large,
    token_mismatch,
    validation_error,
)
from dynamoxy.events import EventKind
from dynamoxy.expressions import Condition, ExpressionBuilder, UpdateAction, as_condition
from dynamoxy.schema import WRITE_ID_ATTRIBUTE, bound_repository, key_model, schema_of

if TYPE_CHECKING:
    from collections.abc import Awaitable, Callable, Mapping, Sequence
    from decimal import Decimal
    from types import TracebackType

    from dynamoxy._pydantic import PydanticModel
    from dynamoxy.client import Client
    from dynamoxy.expressions import KeyValue
    from dynamoxy.models import Model
    from dynamoxy.repository import Repository, _Basis, _View, _WritePlan
    from dynamoxy.schema import _Left

__all__ = ["Get", "Transaction", "transact_get"]

#: Most operations DynamoDB accepts in one transaction.
MAX_OPERATIONS = 100
#: Steps that a transaction may plan. Each makes an operation, and only the check of a delete that found
#: no item is dropped (another step writes its key), so more than two steps for each operation are too many.
_MAX_STEPS = 2 * MAX_OPERATIONS


def check_token(token: str | None) -> str | None:
    """Validates an idempotency token: 1 to 36 characters (DynamoDB's ``ClientRequestToken``).

    Raises:
        TypeError: The token is not a ``str``.
        ValueError: The token is empty, too long or not valid Unicode text.
    """
    if token is not None and not isinstance(token, str):
        raise TypeError(f"an idempotency token is a str, got {type(token).__name__}")
    if token is not None and not 1 <= len(token) <= 36:
        raise ValueError(
            f"an idempotency token has 1 to 36 characters (a UUID fits), got {len(token)}: use a shorter, unique id"
        )
    if token is not None and not token.isascii():
        try:
            token.encode()
        except UnicodeEncodeError:  # its text and the error's hold the token
            raise ValueError("an idempotency token must be valid Unicode text (it holds a lone surrogate)") from None
    return token


class Get[M]:
    """One read of :meth:`dynamoxy.Client.transact_get`: ``Get(User, User.user_id.eq("u1"))``.

    Args:
        model: The model class.
        key: A value for each key field, or for each field their templates use.
    """

    def __init__(self, model: type[M], *key: KeyValue[M], **key_values: Never) -> None:
        self.model = model
        self.key: dict[str, Any] = schema_of(model).read_key(key, key_values, "Get")

    def __repr__(self) -> str:
        return f"Get({self.model.__name__}, {self.key})"


async def transact_get(client: Client, gets: Sequence[Get[Any]]) -> tuple[Any, ...]:
    """Reads items in one consistent snapshot (see :meth:`dynamoxy.Client.transact_get`)."""
    if not gets:
        return ()
    if len(gets) > MAX_OPERATIONS:
        raise ValueError(f"a transaction reads at most {MAX_OPERATIONS} items, got {len(gets)}")
    repositories: dict[type[Any], Repository[Any]] = {}
    for get in gets:
        if get.model not in repositories:
            repositories[get.model] = client.model(get.model)
    items = [{"table_name": repositories[get.model].table_name, "key": get.key} for get in gets]
    output = await client.call("transact_get_items", "TransactGetItems", transact_items=items)
    return tuple(repositories[get.model]._found(item) for get, item in zip(gets, output["responses"], strict=True))


@dataclass(eq=False)
class _Step:
    """A registered operation, planned at commit."""

    description: str
    plan: Callable[[], Awaitable[_WritePlan | list[dict[str, Any]]]]
    #: Of a create, put or save, which store what the instance holds: its repository, it and the call.
    whole: tuple[Repository[Any], Any, str] | None = None


class Transaction:
    """A write transaction; see the module documentation.

    Use it as ``async with client.transaction() as tx:`` (commits at the end) or call
    :meth:`commit` yourself. Registering operations does no I/O.
    """

    def __init__(self, client: Client, *, token: str | None = None) -> None:
        self.client = client
        self.token: str | None = check_token(token)
        # What write ids derive from (ADR 0036): the ClientRequestToken of the commit, unless an earlier
        # transaction used the application's token up (ADR 0056).
        self._request_token = self.token or str(uuid.uuid4())
        self._steps: list[_Step] = []
        self._committed = False
        self._repositories: dict[type[Any], Repository[Any]] = {}
        # A write of one instance with a token that settles its earlier write: the call ran the
        # before_* hooks already (ADR 0046), so its updates and deletes do not run them again.
        self._hooked = False
        self._view: _View | None = None  # the item of that earlier write, on which it is made
        self._basis: _Basis | None = None  # and what the call was made with
        self._alone = False  # the one write of update(token=) or delete(token=)
        self._sent: list[_WritePlan] | None = None  # the list that takes its plan: none is held, which would be a cycle

    def __len__(self) -> int:
        return len(self._steps)

    def _repository(self, model: type[Any], target: Any = None) -> Repository[Any]:
        """The repository that plans a write: the one ``target`` is bound to, if it uses this client."""
        bound = bound_repository(target, model, self.client)
        if bound is not None:
            return bound
        repository = self._repositories.get(model)
        if repository is None:
            repository = self._repositories[model] = self.client.model(model)
        return repository

    def _version_seed(self) -> str | None:
        """What the version tokens of the next operation derive from (``None``: random ones).

        With an idempotency token, the token and the operation's position, so that the
        transaction planned again with the token sends the same request (DynamoDB refuses a
        different one).
        """
        return None if self.token is None else f"{self.token}#{len(self._steps)}"

    def _write_seed(self) -> str:
        """What the write id of the next operation derives from: the request token and its position.

        The commit settles an unknown outcome by finding one of them in its item (ADR 0036); with
        an idempotency token, the transaction planned again stores the same ids, and sends the
        same request.
        """
        return f"{self._request_token}#{len(self._steps)}"

    def _add(
        self,
        description: str,
        plan: Callable[[], Awaitable[Any]],
        whole: tuple[Repository[Any], Any, str] | None = None,
    ) -> Self:
        if self._committed:
            raise RuntimeError("this transaction was committed already; start a new one")
        self._steps.append(_Step(description, plan, whole))
        return self

    # ---- model operations -------------------------------------------------------------------

    def create[M: Model | PydanticModel](self, item: M, *, condition: Condition[M] | None = None) -> Self:
        """Creates an item (fails the transaction if the key exists)."""
        repository, seed, write_seed = self._repository(type(item), item), self._version_seed(), self._write_seed()
        guard = self.token is not None
        return self._add(
            f"create {type(item).__name__}",
            lambda: repository._plan_put(
                item, "create", condition, version_seed=seed, write_seed=write_seed, repeat_guard=guard
            ),
            (repository, item, "transaction().create()"),
        )

    def put[M: Model | PydanticModel](self, item: M, *, condition: Condition[M] | None = None) -> Self:
        """Writes an item, replacing any item with the same key."""
        repository, seed, write_seed = self._repository(type(item), item), self._version_seed(), self._write_seed()
        guard = self.token is not None
        return self._add(
            f"put {type(item).__name__}",
            lambda: repository._plan_put(
                item, "put", condition, version_seed=seed, write_seed=write_seed, repeat_guard=guard
            ),
            (repository, item, "transaction().put()"),
        )

    def save[M: Model | PydanticModel](self, item: M, *, condition: Condition[M] | None = None) -> Self:
        """Writes an item with optimistic locking (versioned models)."""
        repository, seed, write_seed = self._repository(type(item), item), self._version_seed(), self._write_seed()
        guard = self.token is not None
        return self._add(
            f"save {type(item).__name__}",
            lambda: repository._plan_put(
                item, "save", condition, version_seed=seed, write_seed=write_seed, repeat_guard=guard
            ),
            (repository, item, "transaction().save()"),
        )

    # The actions and the condition must be the model's: of the instance, of ``model=``, or (for a
    # key without ``model=``) of one model, which the actions name. A key is typed without
    # ``model=`` only as what ``Model.key()`` returns, a tuple or a plain value, so that an instance
    # of another model never matches that overload.
    @overload
    def update[M: Model | PydanticModel](
        self, target: M, *actions: UpdateAction[M], condition: Condition[M] | None = None, upsert: bool = False
    ) -> Self: ...
    @overload
    def update[M: Model | PydanticModel](
        self,
        target: object,
        *actions: UpdateAction[M],
        condition: Condition[M] | None = None,
        model: type[M],
        upsert: bool = False,
    ) -> Self: ...
    @overload
    def update[M](
        self,
        target: KeyValue[M] | Mapping[str, Any] | tuple[Any, ...] | str | int | Decimal | bytes,
        *actions: UpdateAction[M],
        condition: Condition[M] | None = None,
        upsert: bool = False,
    ) -> Self: ...
    def update(
        self,
        target: Any,
        *actions: UpdateAction,
        condition: Condition | None = None,
        model: type[Any] | None = None,
        upsert: bool = False,
    ) -> Self:
        """Updates an item: an instance, or a stored key.

        A key made of key values (``User.user_id.eq("u1")``) names its model (actions of another
        model raise ``ValueError``), and so do model attributes in the actions; else give
        ``model=``. Instances are refreshed
        after the commit: an instance whose version the update checked applies the update to the
        item as it was loaded, like DynamoDB does; others (models without a version, instances that
        were never loaded) read their item after the commit (one consistent ``GetItem``), since
        another writer may have changed it since it was read.
        """
        resolved = model or _model_of(target, actions)
        repository, seed, write_seed = self._repository(resolved, target), self._version_seed(), self._write_seed()
        guard = self.token is not None
        return self._add(
            f"update {resolved.__name__}",
            lambda: repository._plan_update(
                target,
                actions,
                condition,
                upsert,
                version_seed=seed,
                write_seed=write_seed,
                repeat_guard=guard,
                hooked=self._hooked,
                view=self._view,
                basis=self._basis,
            ),
        )

    @overload
    def delete[M: Model | PydanticModel](self, target: M, *, condition: Condition[M] | None = None) -> Self: ...
    @overload
    def delete[M: Model | PydanticModel](
        self, target: object, *, condition: Condition[M] | None = None, model: type[M]
    ) -> Self: ...
    @overload
    def delete[M](
        self, target: KeyValue[M] | tuple[KeyValue[M], ...], *, condition: Condition[M] | None = None
    ) -> Self: ...
    def delete(self, target: Any, *, condition: Condition | None = None, model: type[Any] | None = None) -> Self:
        """Deletes an item: an instance, key values (``User.user_id.eq("u1")``), or another key with ``model=``.

        As in DynamoDB, ``condition`` also applies when nothing is stored: a condition that does
        not hold for the missing item cancels the transaction.
        """
        resolved = model or _model_of(target, ())
        repository = self._repository(resolved, target)
        return self._delete(repository, target, condition, repository._leaves(target))

    def _delete(
        self, repository: Repository[Any], target: Any, condition: Condition | None, left: _Left | None
    ) -> Self:
        """Adds a delete. ``left``: what the instance held as it was called (:meth:`Repository._leaves`)."""
        return self._add(
            f"delete {repository.model_class.__name__}",
            lambda: repository._plan_delete(target, condition, hooked=self._hooked, view=self._view, left=left),
        )

    def check[M](self, model: type[M], key: Mapping[str, Any] | Any, condition: Condition[M]) -> Self:
        """Requires ``condition`` to hold for an item without writing it (``ConditionCheck``).

        Example::

            tx.check(Account, Account.account_id.eq("a1"), Account.status == "open")
        """
        repository = self._repository(model)
        checked = repository.schema.check_expression(condition)
        if checked is None:
            raise ValueError("check() needs a condition")

        async def plan() -> list[dict[str, Any]]:
            builder = ExpressionBuilder()
            return [
                {
                    "kind": "condition_check",
                    "table_name": repository.table_name,
                    "key": repository._write_key(key),  # not a guard item's, nor another model's
                    "condition_expression": builder.condition(checked),
                    "return_values_on_condition_check_failure": "ALL_OLD",
                    **builder.arguments(),
                }
            ]

        return self._add(f"check {model.__name__}", plan)

    # ---- dict-level operations ----------------------------------------------------------------

    def put_item(self, table: str, item: Mapping[str, Any], *, condition: Condition | None = None) -> Self:
        """Writes a raw item to a table (logical name)."""
        return self._add(f"put {table}", self._raw("put", table, {"item": dict(item)}, condition))

    def update_item(
        self, table: str, key: Mapping[str, Any], *actions: UpdateAction, condition: Condition | None = None
    ) -> Self:
        """Updates a raw item."""
        return self._add(f"update {table}", self._raw("update", table, {"key": dict(key)}, condition, actions))

    def delete_item(self, table: str, key: Mapping[str, Any], *, condition: Condition | None = None) -> Self:
        """Deletes a raw item."""
        return self._add(f"delete {table}", self._raw("delete", table, {"key": dict(key)}, condition))

    def check_item(self, table: str, key: Mapping[str, Any], condition: Condition) -> Self:
        """Requires ``condition`` to hold for a raw item."""
        return self._add(f"check {table}", self._raw("condition_check", table, {"key": dict(key)}, condition))

    def _raw(
        self,
        kind: str,
        table: str,
        fields: dict[str, Any],
        condition: Condition | None,
        actions: Sequence[UpdateAction] = (),
    ) -> Callable[[], Awaitable[list[dict[str, Any]]]]:
        async def plan() -> list[dict[str, Any]]:
            builder = ExpressionBuilder()
            operation: dict[str, Any] = {
                "kind": kind,
                "table_name": self.client.table_name(table),
                **fields,
                "return_values_on_condition_check_failure": "ALL_OLD",
            }
            if actions:
                operation["update_expression"] = builder.update(actions)
            checked = as_condition(condition)
            if checked is not None:
                operation["condition_expression"] = builder.condition(checked)
            operation.update(builder.arguments())
            return [operation]

        return plan

    # ---- commit -------------------------------------------------------------------------------

    async def commit(self) -> None:
        """Plans every operation (running ``before_*`` hooks) and writes them atomically.

        Raises:
            TransactionCanceledError: DynamoDB canceled the transaction; see
                ``error.cancellation_reasons``.
            WriteOutcomeUnknownError: An attempt may have been applied and no item the
                transaction puts or updates holds its write id (ADR 0036).
            ValidationError: More than 100 operations, two operations on one item, or a value or
                key DynamoDB would refuse (a transaction without operations does nothing).
        """
        if self._committed:
            raise RuntimeError("this transaction was committed already")
        self._committed = True
        if not self._steps:
            return
        try:
            operations, owners, plans = await self._plan()
            if self._sent is not None:
                self._sent.extend(plans)
        except BaseException:
            # Nothing was sent (a before_* hook or a validation raised, or the commit was cancelled
            # while it planned): the transaction may be committed again.
            self._committed = False
            raise
        from dynamoxy.repository import _drop_pending, _end_pending

        settled: dict[int, dict[str, Any] | None] | None = None  # by plan: its item, when settled
        if operations:
            sent = self._request_token if self.token is None else self.client._used_up.current(self.token)
            for plan in plans:
                plan.token = self.token
            try:
                await self.client.call(
                    "transact_write_items",
                    "TransactWriteItems",
                    transact_items=operations,
                    client_request_token=sent,
                )
            except TransactionCanceledError as error:
                if self.token is None or not self._applied_before(error, owners):
                    if self.token is not None and self._outdated(error, owners):
                        self.client._used_up.used_up(self.token, sent)
                    _undo_hooks(plans)
                    self._explain(error, owners)
                    raise
                # A repeat of a transaction with this idempotency token that DynamoDB no longer
                # knows: an item still holds the id the token derived for it (ADR 0046).
                try:
                    settled = await self._settled_items(error, plans, read=False)
                except BaseException:  # cut or failed as it looked: the earlier one was applied
                    self._keep_pending(plans)
                    raise
            except IdempotentParameterMismatchError as error:
                if self.token is None:
                    raise
                # A repeat with this token that is not the same request (timestamps, a version
                # loaded since): the earlier one was applied when an item holds its id (ADR 0046).
                try:
                    settled = await self._settled_items(error, plans, deletes=self._only_deletes(owners, plans))
                except IdempotentParameterMismatchError:
                    raise token_mismatch(error) from error  # applied and written since, or canceled: nothing tells
                except BaseException:  # cut or failed as it looked: the earlier one may have been applied
                    self._keep_pending(plans)
                    raise
            except WriteOutcomeUnknownError as error:
                try:
                    if self.token is None:
                        await self._settle(error, plans)
                    else:  # an earlier commit with this token may have applied it, made on other items
                        settled = await self._settled_items(error, plans, deletes=self._only_deletes(owners, plans))
                except BaseException:
                    self._keep_pending(plans)
                    raise
            except DynamoxyError:  # an answer: nothing was applied
                _undo_hooks(plans)
                raise
            except BaseException:
                # Cut once the request may have been sent (cancelled): each instance keeps its
                # write pending, which its next write settles (ADR 0046).
                self._keep_pending(plans)
                raise
        for planned in plans:
            planned.written = True
        # Every write was made: every instance is final before the first after_* hook runs, also
        # when a read-back (an update that checked no version) fails or is cancelled. A cancelled
        # one leaves the instances after it without a read-back (they forget their stored copy).
        # An instance that fails to apply (an ItemDecodeError of the item read back, an after_load
        # hook) does not stop the others; its after_* hook does not run, and its error is raised
        # once every hook ran.
        cancelled: BaseException | None = None
        errors: list[Exception] = []
        applied: list[_WritePlan] = []
        for position, plan in enumerate(plans):
            owner_state = plan.repository.schema.state(plan.owner) if plan.owner is not None else None
            try:
                if settled is not None and position in settled:
                    plan.gone = plan.gone or (self._alone and settled[position] is None and plan.unread is None)
                    plan.repository._settled_instance(plan, settled[position])
                else:
                    await plan.apply(None, read=cancelled is None)
            except asyncio.CancelledError as error:
                cancelled = error
            except Exception as error:  # noqa: BLE001 - raised once every instance is final
                errors.append(error)
                if plan.owner is not None and plan.mode == "update":
                    # The update was made, and the instance is not what it left.
                    if plan.basis is not None:
                        plan.repository._leave_unread(plan.owner, plan.basis)
                    else:
                        plan.repository._fall_behind(plan.owner)
            else:
                applied.append(plan)
            if owner_state is not None:
                _drop_pending(owner_state, [plan])
                known = plan.known or ()
                if self.token is not None and plan.write_id is not None:
                    # Perhaps a repeat, which DynamoDB answers as the first attempt: a write that was cut
                    # after that one may be stored on top of it. Not a delete: only an item that is gone tells
                    # of it, which may be another writer's doing by now.
                    known = [write for write in known if write.mode == "delete"]
                # Its write is applied: what else it was planned with is settled or not stored.
                _end_pending(owner_state, known, deleted=plan.mode == "delete")
        if cancelled is not None:
            # The hooks do not run, and the caller cannot tell that the transaction was applied: the
            # next writes of its instances do (ADR 0046).
            self._keep_pending(plans)
            raise cancelled
        if self._alone and plans[0].unread is not None:
            # An update(token=) answers with the item, which its instance does not hold.
            failed = plans[0].unread
            self._keep_pending(plans)
            raise plans[0].repository._applied_unread(failed) from failed
        if self._alone and plans[0].gone:
            raise plans[0].repository._not_found(plans[0].key, None, "does not exist")
        for plan in applied:
            if plan.after is None:
                continue
            try:
                await plan.after()
            except Exception as error:  # noqa: BLE001 - raised once every hook ran
                errors.append(error)
            except BaseException:
                self._keep_pending(plans)  # cancelled, as above
                raise
        if errors:
            raise errors[0]

    async def _plan(self) -> tuple[list[dict[str, Any]], list[tuple[int, _WritePlan | None, Any]], list[_WritePlan]]:
        """Plans every step (running ``before_*`` hooks): the operations, their owners and the plans."""
        plans: list[_WritePlan] = []
        try:
            operations, owners = await self._plan_steps(plans)
        except BaseException:
            _undo_hooks(plans)
            raise
        return operations, owners, plans

    async def _plan_steps(
        self, plans: list[_WritePlan]
    ) -> tuple[list[dict[str, Any]], list[tuple[int, _WritePlan | None, Any]]]:
        """:meth:`_plan`, which adds to ``plans`` as it goes."""
        operations: list[dict[str, Any]] = []
        owners: list[tuple[int, _WritePlan | None, Any]] = []  # per operation: (step, plan, explain)
        if len(self._steps) > _MAX_STEPS:  # before the hooks, and the reads that deletes and updates make
            raise validation_error(
                f"the transaction has {len(self._steps)} steps, each of at least one operation; "
                f"DynamoDB allows {MAX_OPERATIONS}"
            )
        # What the instances hold as the commit is called: a step waits for the hooks and reads of those before it.
        held = [
            whole[0]._held(whole[1]) if index and (whole := step.whole) is not None else None
            for index, step in enumerate(self._steps)
        ]
        for index, step in enumerate(self._steps):
            if (called := held[index]) is not None and (whole := step.whole) is not None:
                repository, instance, operation = whole
                repository._refuse_replaced(instance, operation, called)
            planned = await step.plan()
            if isinstance(planned, list):
                for operation in planned:
                    operations.append(operation)
                    owners.append((index, None, operation))
                continue
            # A plan may have no operations (a delete of an item that is not stored, unique
            # guards): it is only finalized.
            plans.append(planned)
            state = planned.repository.schema.state(planned.owner) if planned.owner is not None else None
            if planned.known is None:  # else as it was planned, before what it read
                planned.known = list(state.pending or ()) if state is not None else []
            if self.token is not None and planned.basis is not None:  # DynamoDB may answer for an earlier attempt
                planned.basis = planned.basis.after(one for one in planned.known if one.is_same(planned))
            for operation, explain in zip(planned.plan.operations, planned.plan.explain, strict=True):
                operations.append(operation)
                owners.append((index, planned, explain))
        self._drop_absence_checks(operations, owners)
        self._check_items_once(operations, owners)
        if len(operations) > MAX_OPERATIONS:
            raise validation_error(
                f"the transaction has {len(operations)} operations (guard items of unique attributes included); "
                f"DynamoDB allows {MAX_OPERATIONS}"
            )
        return operations, owners

    async def _settle(self, error: DynamoxyError, plans: list[_WritePlan]) -> None:
        """Returns when an item the transaction writes holds its write id: the transaction was applied.

        A transaction is applied whole or not at all, so one item that holds the id this
        transaction derived for it proves that every operation was applied (ADR 0036). The items
        are read with strong consistency, one by one, until one holds its id. Otherwise ``error``
        is raised: the transaction may not have been applied, may still be in flight, or another
        writer may have written its items since (a transaction of deletes and checks only, or of
        models with ``write_ids=False``, stores no id and stays unknown).

        Raises:
            WriteOutcomeUnknownError: The items could not be read: nothing tells.
        """
        for plan in plans:
            if plan.write_id is None or not plan.plan.operations:
                continue
            repository = plan.repository
            try:
                with renewed_deadline():  # the commit may have been cut at a dynamoxy.deadline()
                    item = await repository._get_raw(plan.key, consistent=True)
            except DynamoxyError as failed:
                if isinstance(error, WriteOutcomeUnknownError):
                    raise error from None  # the transaction's outcome is what matters; the read changes nothing
                raise self._used_token(failed, plan) from failed
            if item is not None and item.get(WRITE_ID_ATTRIBUTE) == plan.write_id:
                self._emit_settled(plan)
                return
        raise error

    def _applied_before(
        self, error: TransactionCanceledError, owners: list[tuple[int, _WritePlan | None, Any]]
    ) -> bool:
        """Whether a failed condition found an item that holds the id this transaction derived for it.

        Only a transaction with the same idempotency token derives the same ids: such an item
        shows that the transaction was applied before, as a whole (ADR 0046).
        """
        for reason in cancellation_reasons(error):
            if reason.code != "ConditionalCheckFailed" or reason.index >= len(owners) or reason.item is None:
                continue
            plan = owners[reason.index][1]
            if plan is not None and plan.write_id is not None and reason.item.get(WRITE_ID_ATTRIBUTE) == plan.write_id:
                return True
        return False

    @staticmethod
    def _outdated(error: TransactionCanceledError, owners: list[tuple[int, _WritePlan | None, Any]]) -> bool:
        """Whether the canceled request can never be applied: it requires a version its item no longer has.

        A version is never stored again once another write replaced it, so sending the same request again,
        by anyone, is canceled again (ADR 0056). Nor does an item that has one lose it, for a request that requires
        that there is none yet. (An item that is gone may be stored again without one, by an older release of the
        application.) Any other condition may hold later.
        """
        for reason in cancellation_reasons(error):
            if reason.code != "ConditionalCheckFailed" or reason.index >= len(owners):
                continue
            _, plan, explain = owners[reason.index]
            if plan is None or explain is None or explain[0] != "item" or plan.mode not in ("save", "update", "delete"):
                continue
            version = plan.repository.schema.version_field
            if version is None:
                continue
            stored = (reason.item or {}).get(version.attribute)
            if plan.expected is None:
                # A save() requires so of an instance that was loaded, and otherwise that there is no item.
                if stored is not None and (plan.checked or (plan.mode == "save" and plan.loaded)):
                    return True
            elif stored != version.codec.encode(plan.expected):
                return True
        return False

    async def _settled_items(
        self, error: DynamoxyError, plans: list[_WritePlan], *, read: bool = True, deletes: bool = False
    ) -> dict[int, dict[str, Any] | None]:
        """The items of an applied repeat of this transaction, by plan, for its instances (ADR 0046).

        With ``read`` it must first find one item that holds its id (else ``error`` is raised), or
        with ``deletes`` (:meth:`_only_deletes`) that every item is gone.
        The instances then become their items as stored now; an instance whose item no longer
        holds its id (another writer wrote it since, or deleted it) forgets its stored copy, but
        for an ``update(token=)``, which answers with the item as stored now whoever wrote it.
        """
        if read:
            try:
                await self._settle(error, plans)
            except WriteOutcomeUnknownError:
                raise
            except DynamoxyError:
                # A transaction of deletes stores no write id: planned again once its items are
                # gone (no guard items to delete), it is another request, done when they are.
                if not deletes or not await self._all_gone(plans):
                    raise
                self._emit_settled(plans[0])
        else:
            self._emit_settled(plans[0] if plans else None)
        items: dict[int, dict[str, Any] | None] = {}
        for position, plan in enumerate(plans):
            if plan.mode == "delete" or plan.owner is None or not plan.plan.operations:
                continue
            try:
                with renewed_deadline():
                    item = await plan.repository._get_raw(plan.key, consistent=True)
            except DynamoxyError as failed:
                item, plan.unread = None, failed
            own = item is not None and item.get(WRITE_ID_ATTRIBUTE) == plan.write_id
            answers = self._alone and plan.mode == "update" and not plan.repository._not_own(item or {})
            items[position] = item if own or answers else None
        return items

    @staticmethod
    def _only_deletes(owners: list[tuple[int, _WritePlan | None, Any]], plans: list[_WritePlan]) -> bool:
        """Whether items that are gone are all that this transaction asks for, whoever deleted them.

        Not with another operation, a condition or a version: the earlier request with its token may have
        been canceled, and another writer have deleted the items since (ADR 0056). An instance whose
        earlier delete was cut is deleted once its item is gone, as without a token (ADR 0044).
        """

        def cut(plan: _WritePlan) -> bool:
            state = plan.repository.schema.state(plan.owner) if plan.owner is not None else None
            return state is not None and any(write.mode == "delete" for write in state.pending or ())

        return (
            bool(plans)
            and all(plan is not None for _, plan, _ in owners)
            and all(plan.mode == "delete" and (plan.unconditional or cut(plan)) for plan in plans)
        )

    async def _all_gone(self, plans: list[_WritePlan]) -> bool:
        """Whether a consistent read finds none of the items ``plans`` delete."""
        for plan in plans:
            try:
                with renewed_deadline():
                    if await plan.repository._get_raw(plan.key, consistent=True) is not None:
                        return False
            except DynamoxyError as failed:
                raise self._used_token(failed, plan) from failed
        return True

    def _used_token(self, failed: DynamoxyError, plan: _WritePlan) -> Exception:
        """The error of a ``token`` that DynamoDB knows from another request, when its items cannot be read."""
        return self.client._outcome_unknown(
            "a transaction with this token was made before, and reading its items to tell whether it was this one "
            f"failed: {failed}; make the same call again, or read the items",
            table=plan.repository.table_name,
        )

    def _emit_settled(self, plan: _WritePlan | None) -> None:
        self.client.events.emit(
            EventKind.REQUEST_OUTCOME_SETTLED,
            "a transaction was applied by an earlier attempt (an item holds its write id)",
            {
                "operation": "TransactWriteItems",
                "table": plan.repository.table_name if plan is not None else None,
                "model": plan.repository.model_class.__name__ if plan is not None else None,
            },
        )

    @staticmethod
    def _keep_pending(plans: list[_WritePlan]) -> None:
        """Keeps each write of an instance pending on it: the commit's outcome is unknown to its caller (ADR 0046)."""
        for plan in plans:
            if plan.owner is not None and (plan.write_id is not None or plan.mode == "delete"):
                plan.repository._keep_pending(plan.repository.schema.state(plan.owner), plan)

    def _check_items_once(
        self, operations: list[dict[str, Any]], owners: list[tuple[int, _WritePlan | None, Any]]
    ) -> None:
        """Refuses, before any request, a transaction with two operations on one item.

        DynamoDB refuses them with a ``ValidationException`` that names no operation. Guard items
        of unique values count: two steps that take the same value, or one that frees a value and
        another that takes it (moving it between items), write the same guard item.

        Raises:
            ValidationError: Two operations address the same item.
        """
        seen: dict[Any, int] = {}
        for position, (operation, (step, plan, explain)) in enumerate(zip(operations, owners, strict=True)):
            identity = self._item_identity(operation, plan)
            if identity is None:
                continue  # a dict-level put: its key attributes are not known here
            first = seen.setdefault(identity, position)
            if first == position:
                continue
            what = self._item_described(owners[first]) or self._item_described((step, plan, explain)) or "one item"
            positions = sorted({owners[first][0], step})
            named = " and ".join(f"step {index + 1} ({self._steps[index].description})" for index in positions)
            raise validation_error(
                f"the transaction writes {what} twice ({named if len(positions) > 1 else f'{named}, twice'}), "
                "and DynamoDB allows one operation per item in a transaction: write them in separate transactions"
            )

    @staticmethod
    def _item_identity(operation: dict[str, Any], plan: _WritePlan | None) -> Any:
        """The table and key of the item an operation writes, ``None`` when not known."""
        key = operation.get("key")
        if key is None and plan is not None:
            item = operation.get("item") or {}
            key = {name: item.get(name) for name in plan.repository.schema._key_attributes}
        if key is None:
            return None
        return (operation["table_name"], frozenset((name, request_identity(value)) for name, value in key.items()))

    def _drop_absence_checks(
        self, operations: list[dict[str, Any]], owners: list[tuple[int, _WritePlan | None, Any]]
    ) -> None:
        """Drops the absence checks of deletes of missing items whose key another step writes.

        A delete of an item its read did not find only checks that none is stored at the commit;
        another step's write of that key (a create after the delete) has its own condition, a
        second delete of the key needs one check of the two, and DynamoDB allows one operation
        per item.
        """
        written = {
            self._item_identity(operation, plan)
            for operation, (_, plan, _) in zip(operations, owners, strict=True)
            if plan is None or not plan.checks_absence_only
        }
        kept: list[tuple[dict[str, Any], tuple[int, _WritePlan | None, Any]]] = []
        for operation, owner in zip(operations, owners, strict=True):
            plan = owner[1]
            if plan is not None and plan.checks_absence_only:
                identity = self._item_identity(operation, plan)
                if identity in written:
                    continue  # another step writes the key, or checks its absence already
                written.add(identity)
            kept.append((operation, owner))
        operations[:] = [operation for operation, _ in kept]
        owners[:] = [owner for _, owner in kept]

    @staticmethod
    def _item_described(owner: tuple[int, _WritePlan | None, Any]) -> str | None:
        _, plan, explain = owner
        if plan is not None and isinstance(explain, tuple) and explain and explain[0] in ("guard", "owned guard"):
            return f"the guard item of a value of {plan.repository.model_class.__name__}.{explain[1].name}"
        if plan is not None:
            return f"one {plan.repository.model_class.__name__} item"
        return None

    def _explain(self, error: TransactionCanceledError, owners: list[tuple[int, _WritePlan | None, Any]]) -> None:
        reasons: list[CancellationReason] = []
        errors: list[DynamoxyError] = []
        for reason in cancellation_reasons(error):
            if reason.index >= len(owners):
                reasons.append(reason)
                continue
            step_index, plan, explain = owners[reason.index]
            specific: DynamoxyError | None = None
            if reason.code == "ConditionalCheckFailed" and plan is not None:
                specific = plan.repository.explain_failure(explain, reason.item, plan, error)
            elif reason.code == "ConditionalCheckFailed" and explain is not None:
                specific = self._condition_failed(self._steps[step_index].description, explain, reason.item, error)
            elif reason.code == "ValidationError":
                specific = item_too_large(reason.message, self._steps[step_index].description, error)
            if specific is not None:
                errors.append(specific)
            reasons.append(
                CancellationReason(
                    index=reason.index,
                    code=reason.code,
                    message=reason.message,
                    item=reason.item,
                    error=specific,
                    operation=self._steps[step_index].description,
                    step=step_index,
                )
            )
        error._explained_reasons = reasons  # pyrefly: ignore[missing-attribute]  # ty: ignore[missing-attribute]
        error.errors = tuple(errors)

    @staticmethod
    def _condition_failed(
        description: str, operation: dict[str, Any], item: dict[str, Any] | None, cause: TransactionCanceledError
    ) -> DynamoxyError:
        """The error of a failed check or dict-level condition (``operation`` as sent)."""
        detail = "see .item" if item is not None else "no item has the key: .item is None"
        message = f"{description}: the condition failed ({detail})"
        key = operation.get("key")
        return condition_failed(message, item, dict(key) if key is not None else None, cause)

    async def __aenter__(self) -> Self:
        return self

    async def __aexit__(
        self, exc_type: type[BaseException] | None, exc: BaseException | None, traceback: TracebackType | None
    ) -> None:
        if exc_type is None:
            await self.commit()


def _undo_hooks(plans: list[_WritePlan]) -> None:
    """The transaction was not made: its puts leave nothing of their ``before_save`` hooks in the instances."""
    for plan in plans:
        plan.undo_hooks()


def _model_of(target: Any, actions: Sequence[UpdateAction]) -> type[Any]:
    from dynamoxy.attributes import FieldPath

    if hasattr(type(target), "__dynamoxy_build_schema__") and not isinstance(target, type):
        return type(target)
    model = key_model(target)
    for action in actions:
        path = action.path
        if not isinstance(path, FieldPath):
            continue
        if model is None:
            return path.model
        if issubclass(path.model, model):
            model = path.model  # a subclass's action says more than a key value of its base class
        elif not issubclass(model, path.model):
            raise ValueError(
                f"the key is of {model.__name__}, and an action changes {path.model.__name__}.{path.field_name}, "
                "a field of another model"
            )
    if model is None:
        raise TypeError("cannot tell the model of this operation; pass model=User")
    return model
