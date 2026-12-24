import asyncio

import dynamoxy
import pytest
from dynamoxy import testing

from app import (
    MODELS,
    AccountIdTakenError,
    AccountNotActiveError,
    AccountNotFoundError,
    MemberNotFoundError,
    add_member,
    change_member_email,
    create_api_key,
    erase_account,
    get_erasure_report,
    look_up_api_key,
    sign_up,
)
from tests.conftest import key_hash, populate, stored, unique_guards


def left_over(client: dynamoxy.Client) -> list[str]:
    """Stored items other than erasure records."""
    return [str(i["pk"]) for i in testing.items(client, MODELS[0]) if not str(i["pk"]).startswith("ERASURE#")]


async def test_erases_everything_and_frees_every_value(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 1200, keys=120)
    report = await erase_account(client, "a1")
    assert report.completed and report.failures == () and report.stopped_by is None
    assert (report.members_total, report.members_erased) == (1200, 1200)
    assert (report.api_keys_total, report.api_keys_erased) == (120, 120)
    assert left_over(client) == []
    # the same people sign up again
    await sign_up(client, "a2", "Acme", "sub-a1", "bill@a1.example")
    await add_member(client, "a2", "m0", "N", "m0@a1.example", "a1-0")
    await create_api_key(client, "a2", key_hash("a1-0"), "again")
    assert await erase_account(client, "a1") == report
    assert await get_erasure_report(client, "a1") == report
    with pytest.raises(AccountIdTakenError):
        await sign_up(client, "a1", "Acme", "fresh", "fresh@x.example")
    assert await look_up_api_key(client, key_hash("a1-0")) is not None


async def test_leaves_other_accounts_alone(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 3, keys=1)
    await populate(client, "a2", 3, keys=1)
    marks = ("ACCOUNT#a2", "@a2.example", "sub-a2", "'account_id': 'a2'", "#a2-")

    def of_a2() -> list[str]:
        return sorted(str(i) for i in testing.items(client, MODELS[0]) if any(m in str(i) for m in marks))

    before = of_a2()
    assert len(before) >= 12
    await erase_account(client, "a1")
    assert of_a2() == before


async def test_unknown_account(client: dynamoxy.Client) -> None:
    with pytest.raises(AccountNotFoundError):
        await erase_account(client, "nope")
    assert await get_erasure_report(client, "nope") is None


async def test_nobody_joins_or_changes_while_erasing(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 600, keys=1)
    first = await erase_account(client, "a1", time_budget=0)
    assert not first.completed and first.stopped_by == "the time budget ran out"
    assert 0 < first.members_erased < 600
    with pytest.raises(AccountNotActiveError):
        await add_member(client, "a1", "late", "L", "late@x.example")
    with pytest.raises(AccountNotActiveError):
        await change_member_email(client, "a1", "m0599", "moved@x.example")
    with pytest.raises(AccountNotActiveError):
        await create_api_key(client, "a1", key_hash("late"), "late")
    assert await look_up_api_key(client, key_hash("a1-0")) is None
    second = await erase_account(client, "a1", time_budget=0)
    assert second.completed and second.members_erased == 600
    assert left_over(client) == []


async def test_joins_racing_with_the_erasure_leave_nobody(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 30)

    async def join(n: int) -> None:
        try:
            await add_member(client, "a1", f"r{n}", "R", f"r{n}@x.example")
        except AccountNotActiveError:
            pass

    async def move(n: int) -> None:
        try:
            await change_member_email(client, "a1", f"m{n:04d}", f"moved{n}@x.example")
        except (AccountNotActiveError, MemberNotFoundError):
            pass

    testing.inject_fault(client, operation="TransactWriteItems", latency=0.01, times=20)
    joins = [join(n) for n in range(40)] + [move(n) for n in range(30)]
    results = await asyncio.gather(*joins[:35], erase_account(client, "a1"), *joins[35:])
    report = results[35]
    assert report is not None and report.completed
    assert report.members_erased == report.members_total >= 30
    assert left_over(client) == []
    assert unique_guards(client) == []


@pytest.mark.parametrize("delay", [0.001, 0.015, 0.04, 0.08])
async def test_a_killed_job_is_finished_by_the_next(client: dynamoxy.Client, delay: float) -> None:
    await populate(client, "a1", 300, keys=60)
    testing.inject_fault(client, latency=0.005, times=None)
    with pytest.raises(TimeoutError):
        async with asyncio.timeout(delay):
            await erase_account(client, "a1")
    testing.clear_faults(client)
    report = await erase_account(client, "a1")
    assert report.completed
    assert (report.members_erased, report.api_keys_erased) == (300, 60)
    assert left_over(client) == []


async def test_killed_after_the_account_was_deleted(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 2)
    # the last UpdateItem of a run marks the job completed; lose it for good
    testing.inject_fault(client, operation="UpdateItem", error="AccessDeniedException", after=1)
    with pytest.raises(dynamoxy.AccessDeniedError):
        await erase_account(client, "a1")
    report = await erase_account(client, "a1")
    assert report.completed and report.members_erased == 2


async def test_a_store_failure_stops_the_run_and_says_why(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 120)
    testing.inject_fault(client, operation="TransactWriteItems", error="AccessDeniedException", after=1, times=None)
    report = await erase_account(client, "a1")
    testing.clear_faults(client)
    assert not report.completed
    assert report.stopped_by is not None and "AccessDenied" in report.stopped_by
    assert report.members_erased == 33  # two unique values: 33 members to a transaction
    assert len(report.failures) == 87
    assert await get_erasure_report(client, "a1") == report
    done = await erase_account(client, "a1")
    assert done.completed and done.failures == () and done.members_erased == 120


async def test_an_item_that_does_not_decode_is_reported_and_kept(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 3)
    broken = stored(client, "ACCOUNT#a1", "MEMBER#m0001")
    testing.load_items(client, MODELS[1], [{**broken, "email": 5}])
    report = await erase_account(client, "a1")
    assert not report.completed and report.stopped_by is None
    assert (report.members_total, report.members_erased) == (3, 2)
    [failure] = report.failures
    assert (failure.kind, failure.item_id) == ("member", "m0001")
    assert "email" in failure.reason and "@" not in failure.reason
    # the account stays, closed, until support has repaired the item
    with pytest.raises(AccountNotActiveError):
        await add_member(client, "a1", "late", "L", "late@x.example")
    testing.load_items(client, MODELS[1], [broken])
    assert (await erase_account(client, "a1")).completed
    assert unique_guards(client) == []


async def test_a_guard_owned_by_another_item_is_reported(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 2)
    guard = next(
        i for i in testing.items(client, MODELS[0]) if str(i["pk"]).endswith("#email#m0@a1.example")
    )
    testing.load_items(client, MODELS[1], [{**guard, "_owner": {"pk": "ACCOUNT#zz", "sk": "MEMBER#zz"}}])
    report = await erase_account(client, "a1")
    assert not report.completed and report.members_erased == 1
    assert [f.item_id for f in report.failures] == ["m0000"]
    assert "a1.example" not in report.failures[0].reason


async def test_an_account_item_that_does_not_decode_is_kept_and_reported(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 1)
    account = stored(client, "ACCOUNT#a1", "PROFILE")
    testing.load_items(client, MODELS[0], [{**account, "billing_email": 5}])
    report = await erase_account(client, "a1")
    assert not report.completed and report.members_erased == 1
    assert [f.kind for f in report.failures] == ["account"]
    testing.load_items(client, MODELS[0], [{**account, "status": "erasing"}])
    assert (await erase_account(client, "a1")).completed
    assert unique_guards(client) == []


async def test_an_api_key_that_cannot_be_deleted_is_reported(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 0, keys=3)
    taken = key_hash("a1-1")
    item = stored(client, f"APIKEY#{taken}", "APIKEY")
    testing.load_items(client, MODELS[2], [{**item, "account_id": "someone-else"}])
    report = await erase_account(client, "a1")
    assert not report.completed and report.api_keys_erased == 2
    assert [(f.kind, f.item_id) for f in report.failures] == [("api_key", taken)]
    assert stored(client, f"APIKEY#{taken}", "APIKEY")["account_id"] == "someone-else"


async def test_two_runs_at_once(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 120, keys=60)
    testing.inject_fault(client, latency=0.002, times=None)
    await asyncio.gather(erase_account(client, "a1"), erase_account(client, "a1"), return_exceptions=True)
    testing.clear_faults(client)
    report = await erase_account(client, "a1")
    assert report.completed and report.failures == ()
    assert (report.members_erased, report.api_keys_erased) == (120, 60)
    assert left_over(client) == []
