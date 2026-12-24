"""Erasing an account: a job that can be stopped at any point and started again.

1. The account is marked `erasing`. Every write that adds or changes something in an account checks,
   in its own transaction, that the account is active: from here on the account's items only shrink.
2. What there is to erase is counted and stored, before anything is deleted.
3. Members (with their unique-value guards) and keys are deleted page by page.
4. When nothing is left, the account itself is deleted.

"Erased" is the stored total less what is left, so a killed run loses no count.
"""

import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass

import dynamoxy

from app.errors import AccountNotFoundError
from app.models import Account, AccountStatus, ApiKey, ApiKeyRef, ErasureIssue, ErasureJob, Member

_PAGE = 500
_KEYS_PER_TRANSACTION = 50  # two deletes each, of DynamoDB's 100


@dataclass(frozen=True)
class ErasureFailure:
    kind: str  # "member", "api_key" or "account"
    item_id: str  # the member id, key hash or account id
    reason: str


@dataclass(frozen=True)
class ErasureReport:
    account_id: str
    completed: bool
    members_total: int
    members_erased: int
    api_keys_total: int
    api_keys_erased: int
    failures: tuple[ErasureFailure, ...]
    stopped_by: str | None  # why the last run ended before it had tried everything


class _StopRun(Exception):
    pass


async def erase_account(client: dynamoxy.Client, account_id: str, *, time_budget: float | None = None) -> ErasureReport:
    """Erase the account and everything in it, as far as possible; call again until `completed`.

    Args:
        client: The client.
        account_id: The account.
        time_budget: Seconds after which no further page is started (the first of members and of keys is).

    Raises:
        AccountNotFoundError: There is no account and no record of an erasure.
        dynamoxy.DynamoxyError: The store failed before or after the deletions; call again.
    """
    deadline = None if time_budget is None else time.monotonic() + time_budget
    job = await _start(client, account_id)
    if job.completed:
        return await _report(client, job)

    failures: list[ErasureFailure] = []
    stopped_by: str | None = None
    try:
        await _erase_members(client, account_id, failures, deadline)
        await _erase_api_keys(client, account_id, failures, deadline)
    except _StopRun as stop:
        stopped_by = str(stop)

    completed = False
    if stopped_by is None and await _left(client, account_id) == (0, 0):
        accounts = client.model(Account)
        try:
            # Read first: deleting an item that does not decode could leave its unique values taken.
            await accounts.get(Account.account_id.eq(account_id), consistent=True)
            await accounts.delete(Account.account_id.eq(account_id))
            completed = True
        except dynamoxy.DynamoxyError as error:
            failures.append(ErasureFailure("account", account_id, str(error)))

    await _store_failures(client, account_id, failures)
    jobs = client.model(ErasureJob)
    # A run that overlaps this one may have completed the job: never take that back.
    try:
        job = await jobs.update(
            ErasureJob.account_id.eq(account_id),
            ErasureJob.completed.set(completed),
            ErasureJob.stopped_by.set(stopped_by),
            condition=ErasureJob.completed == False,  # noqa: E712
        )
    except dynamoxy.ConditionalCheckFailedError:
        job = await jobs.get_or_raise(ErasureJob.account_id.eq(account_id), consistent=True)
    return await _report(client, job)


async def get_erasure_report(client: dynamoxy.Client, account_id: str) -> ErasureReport | None:
    """The state of an account's erasure, or None if none was started."""
    job = await client.model(ErasureJob).get(ErasureJob.account_id.eq(account_id), consistent=True)
    return None if job is None else await _report(client, job)


async def _start(client: dynamoxy.Client, account_id: str) -> ErasureJob:
    jobs = client.model(ErasureJob)
    job = await jobs.get(ErasureJob.account_id.eq(account_id), consistent=True)
    if job is not None:
        return job
    try:
        await client.model(Account).update(
            Account.account_id.eq(account_id), Account.status.set(AccountStatus.ERASING)
        )
    except dynamoxy.ItemNotFoundError:
        raise AccountNotFoundError("no such account") from None
    except dynamoxy.ItemDecodeError:
        pass  # the update was applied to an item that does not fit the model: erase it all the same
    members, api_keys = await _left(client, account_id)
    try:
        return await jobs.create(ErasureJob(account_id=account_id, members_total=members, api_keys_total=api_keys))
    except dynamoxy.ItemAlreadyExistsError:
        # Another run was first; its totals were taken before anything was deleted.
        return await jobs.get_or_raise(ErasureJob.account_id.eq(account_id), consistent=True)


async def _left(client: dynamoxy.Client, account_id: str) -> tuple[int, int]:
    members = await client.model(Member).query(Member.account_id.eq(account_id), consistent=True).count()
    keys = await client.model(ApiKeyRef).query(ApiKeyRef.account_id.eq(account_id), consistent=True).count()
    return members, keys


def _check_time(deadline: float | None) -> None:
    if deadline is not None and time.monotonic() >= deadline:
        raise _StopRun("the time budget ran out")


def _id_of(key: Mapping[str, object] | None, prefix: str) -> str:
    """The id in a stored key or item (its `sk`), also of an item that cannot be decoded."""
    sk = None if key is None else key.get("sk")
    return sk.removeprefix(prefix) if isinstance(sk, str) else "unknown"


async def _erase_members(
    client: dynamoxy.Client, account_id: str, failures: list[ErasureFailure], deadline: float | None
) -> None:
    members = client.model(Member)

    def undecodable(error: dynamoxy.ItemDecodeError, item: dict[str, object]) -> None:
        # Deleting it blindly could leave its unique values taken for ever, so it is reported.
        failures.append(ErasureFailure("member", _id_of(item, "MEMBER#"), str(error)))

    query = members.query(Member.account_id.eq(account_id), consistent=True).page_size(_PAGE)
    query = query.on_decode_error(undecodable)
    cursor: str | None = None
    while True:
        try:
            page = await (query if cursor is None else query.after(cursor)).page()
        except dynamoxy.DynamoxyError as error:
            raise _StopRun(str(error)) from None
        if page.items:
            try:
                await members.delete_many(page.items)
            except dynamoxy.ItemsNotDeletedError as error:
                failures.extend(
                    ErasureFailure("member", _id_of(f.key, "MEMBER#"), str(f.error)) for f in error.failed
                )
                if error.error is not None:
                    raise _StopRun(str(error.error)) from None
            except dynamoxy.DynamoxyError as error:
                raise _StopRun(str(error)) from None
        cursor = page.cursor
        if cursor is None:
            return
        _check_time(deadline)


async def _erase_api_keys(
    client: dynamoxy.Client, account_id: str, failures: list[ErasureFailure], deadline: float | None
) -> None:
    def undecodable(error: dynamoxy.ItemDecodeError, item: dict[str, object]) -> None:
        failures.append(ErasureFailure("api_key", _id_of(item, "KEY#"), str(error)))

    query = client.model(ApiKeyRef).query(ApiKeyRef.account_id.eq(account_id), consistent=True)
    query = query.page_size(_KEYS_PER_TRANSACTION).on_decode_error(undecodable)
    cursor: str | None = None
    while True:
        try:
            page = await (query if cursor is None else query.after(cursor)).page()
            hashes = [ref.key_hash for ref in page.items]
            if hashes:
                await _delete_keys(client, account_id, hashes, failures)
        except dynamoxy.DynamoxyError as error:
            raise _StopRun(str(error)) from None
        cursor = page.cursor
        if cursor is None:
            return
        _check_time(deadline)


async def _delete_keys(
    client: dynamoxy.Client, account_id: str, hashes: Sequence[str], failures: list[ErasureFailure]
) -> None:
    try:
        async with client.transaction() as tx:
            for key_hash in hashes:
                # Never another account's key: the same hash may have been registered again meanwhile.
                tx.delete(
                    ApiKey.key_hash.eq(key_hash),
                    condition=ApiKey.account_id.not_exists() | (ApiKey.account_id == account_id),
                )
                tx.delete((ApiKeyRef.account_id.eq(account_id), ApiKeyRef.key_hash.eq(key_hash)))
    except dynamoxy.TransactionCanceledError as error:
        if len(hashes) > 1:
            for key_hash in hashes:  # find the ones that are refused
                await _delete_keys(client, account_id, [key_hash], failures)
        elif error.retryable:
            raise
        else:
            reason = "; ".join(str(e) for e in error.errors) or str(error)
            failures.append(ErasureFailure("api_key", hashes[0], reason))


async def _store_failures(client: dynamoxy.Client, account_id: str, failures: list[ErasureFailure]) -> None:
    """Replace the stored failures with those of this run."""
    issues = client.model(ErasureIssue)
    old = await issues.query(ErasureIssue.account_id.eq(account_id), consistent=True).all()
    new = [
        ErasureIssue(account_id=account_id, kind=f.kind, item_id=f.item_id, reason=f.reason[:2000]) for f in failures
    ]
    current = {(issue.kind, issue.item_id) for issue in new}
    await issues.batch_delete([issue for issue in old if (issue.kind, issue.item_id) not in current])
    await issues.batch_put(new)


async def _report(client: dynamoxy.Client, job: ErasureJob) -> ErasureReport:
    account_id = job.account_id
    members, api_keys = (0, 0) if job.completed else await _left(client, account_id)
    issues = await client.model(ErasureIssue).query(ErasureIssue.account_id.eq(account_id), consistent=True).all()
    return ErasureReport(
        account_id=account_id,
        completed=job.completed,
        members_total=job.members_total,
        members_erased=job.members_total - members,
        api_keys_total=job.api_keys_total,
        api_keys_erased=job.api_keys_total - api_keys,
        failures=() if job.completed else tuple(ErasureFailure(i.kind, i.item_id, i.reason) for i in issues),
        stopped_by=None if job.completed else job.stopped_by,
    )
