import asyncio

import dynamoxy
import pytest
from dynamoxy import testing

from app import (
    AccountIdTakenError,
    AccountNotActiveError,
    ApiKeyTakenError,
    BadgeNumberTakenError,
    BillingEmailTakenError,
    EmailTakenError,
    MemberIdTakenError,
    MemberNotFoundError,
    SubdomainTakenError,
    add_member,
    change_member_email,
    create_api_key,
    erase_account,
    look_up_api_key,
    sign_up,
)
from tests.conftest import key_hash, populate, unique_guards


async def test_sign_up_refuses_taken_values_and_repeats_safely(client: dynamoxy.Client) -> None:
    first = await sign_up(client, "a1", "Acme", "Acme", "Bill@x.example")
    again = await sign_up(client, "a1", "Acme", "acme", "bill@x.example")
    assert (again.subdomain, again.billing_email) == (first.subdomain, first.billing_email)
    with pytest.raises(SubdomainTakenError):
        await sign_up(client, "a2", "B", "ACME", "other@x.example")
    with pytest.raises(BillingEmailTakenError):
        await sign_up(client, "a2", "B", "b", "BILL@x.example")
    with pytest.raises(AccountIdTakenError):
        await sign_up(client, "a1", "Other", "other", "other@x.example")


async def test_member_values_are_unique_across_accounts(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 0)
    await populate(client, "a2", 0)
    member = await add_member(client, "a1", "m1", "Ada", "Ada@x.example", "B1")
    assert (await add_member(client, "a1", "m1", "Ada", "ada@x.example", "B1")).version == member.version
    with pytest.raises(EmailTakenError):
        await add_member(client, "a2", "m2", "Bo", "ADA@x.example")
    with pytest.raises(BadgeNumberTakenError):
        await add_member(client, "a2", "m2", "Bo", "bo@x.example", "B1")
    with pytest.raises(MemberIdTakenError):
        await add_member(client, "a1", "m1", "Bo", "bo@x.example")
    with pytest.raises(AccountNotActiveError):
        await add_member(client, "nowhere", "m1", "Bo", "bo@x.example")
    # no badge at all is not a value that collides
    await add_member(client, "a1", "m3", "C", "c@x.example")
    await add_member(client, "a2", "m4", "D", "d@x.example")


async def test_invalid_values_are_refused_before_writing(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 0)
    with pytest.raises(dynamoxy.ValidationError):
        await add_member(client, "a1", "m1", "A", "not-an-email")
    with pytest.raises(dynamoxy.ValidationError):
        await add_member(client, "a1", "m#1", "A", "a@x.example")
    with pytest.raises(dynamoxy.ValidationError):
        await create_api_key(client, "a1", "plain-secret", "k")


async def test_change_email_frees_the_old_one(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 2)
    changed = await change_member_email(client, "a1", "m0000", "New@x.example")
    assert changed.email == "new@x.example"
    assert (await change_member_email(client, "a1", "m0000", "new@x.example")).email == "new@x.example"
    await add_member(client, "a1", "m9", "Z", "m0@a1.example")
    with pytest.raises(EmailTakenError):
        await change_member_email(client, "a1", "m0001", "new@x.example")
    with pytest.raises(MemberNotFoundError):
        await change_member_email(client, "a1", "nobody", "q@x.example")


async def test_concurrent_email_changes_keep_one_guard(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 1)
    results = await asyncio.gather(
        *(change_member_email(client, "a1", "m0000", f"{n}@x.example") for n in range(3)), return_exceptions=True
    )
    assert any(not isinstance(r, BaseException) for r in results)
    assert len([g for g in unique_guards(client) if "#email#" in g]) == 1


async def test_api_keys(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 0)
    await populate(client, "a2", 0)
    made = await create_api_key(client, "a1", key_hash("s"), "ci")
    assert (await create_api_key(client, "a1", key_hash("s"), "ci")).account_id == made.account_id
    with pytest.raises(ApiKeyTakenError):
        await create_api_key(client, "a2", key_hash("s"), "ci")
    found = await look_up_api_key(client, key_hash("s"))
    assert found is not None and found.account_id == "a1"
    assert await look_up_api_key(client, key_hash("unknown")) is None
    with pytest.raises(AccountNotActiveError):
        await create_api_key(client, "nowhere", key_hash("t"), "ci")


async def test_lost_answers_are_settled(client: dynamoxy.Client) -> None:
    await populate(client, "a1", 0)
    fault = testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
    await add_member(client, "a1", "m1", "A", "a@x.example")
    assert fault.triggered == 1
    fault = testing.inject_fault(client, operation="TransactWriteItems", lose_response=True)
    await change_member_email(client, "a1", "m1", "b@x.example")
    assert fault.triggered == 1
    await erase_account(client, "a1")
    assert unique_guards(client) == []
