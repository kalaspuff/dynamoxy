"""The normal operations. Each is safe to call again after a timeout or a lost answer."""

import dynamoxy

from app.errors import (
    AccountIdTakenError,
    AccountNotActiveError,
    ApiKeyTakenError,
    BadgeNumberTakenError,
    BillingEmailTakenError,
    EmailTakenError,
    MemberIdTakenError,
    MemberNotFoundError,
    SubdomainTakenError,
)
from app.models import Account, AccountStatus, ApiKey, ApiKeyRef, ErasureJob, Member

_ATTEMPTS = 3
_ACCOUNT_STEP = 0  # the step of every transaction below that checks the account


def _refused(error: dynamoxy.TransactionCanceledError, step: int) -> bool:
    return any(r.step == step and r.code == "ConditionalCheckFailed" for r in error.cancellation_reasons)


def _taken_field(error: dynamoxy.TransactionCanceledError) -> str | None:
    for specific in error.errors:
        if isinstance(specific, dynamoxy.UniqueConstraintError):
            return specific.field
    return None


async def _is_active(client: dynamoxy.Client, account_id: str) -> bool:
    account = await client.model(Account).get(Account.account_id.eq(account_id), consistent=True)
    return account is not None and account.status == AccountStatus.ACTIVE


async def sign_up(client: dynamoxy.Client, account_id: str, name: str, subdomain: str, billing_email: str) -> Account:
    """Create an account. `account_id` is chosen by the caller (a new UUID) and repeated on retries.

    Raises SubdomainTakenError, BillingEmailTakenError or AccountIdTakenError.
    """
    wanted = Account(account_id=account_id, name=name, subdomain=subdomain, billing_email=billing_email)
    try:
        async with client.transaction() as tx:
            tx.check(ErasureJob, ErasureJob.account_id.eq(account_id), ErasureJob.account_id.not_exists())
            tx.create(wanted)
    except dynamoxy.TransactionCanceledError as error:
        stored = await client.model(Account).get(Account.account_id.eq(account_id), consistent=True)
        if stored is not None:
            same = (stored.name, stored.subdomain, stored.billing_email, stored.status) == (
                wanted.name,
                wanted.subdomain,
                wanted.billing_email,
                AccountStatus.ACTIVE,
            )
            if same:
                return stored
            raise AccountIdTakenError("the account id is in use") from None
        if _refused(error, _ACCOUNT_STEP):
            raise AccountIdTakenError("the account id belonged to an erased account") from None
        match _taken_field(error):
            case "subdomain":
                raise SubdomainTakenError("the subdomain is taken") from None
            case "billing_email":
                raise BillingEmailTakenError("the billing e-mail is taken") from None
            case _:
                raise
    return wanted


async def add_member(
    client: dynamoxy.Client,
    account_id: str,
    member_id: str,
    name: str,
    email: str,
    badge_number: str | None = None,
) -> Member:
    """Add a member to an active account. `member_id` is repeated on retries.

    Raises AccountNotActiveError, EmailTakenError, BadgeNumberTakenError or MemberIdTakenError.
    """
    wanted = Member(account_id=account_id, member_id=member_id, name=name, email=email, badge_number=badge_number)
    try:
        async with client.transaction() as tx:
            tx.check(Account, Account.account_id.eq(account_id), Account.status == AccountStatus.ACTIVE)
            tx.create(wanted)
    except dynamoxy.TransactionCanceledError as error:
        if _refused(error, _ACCOUNT_STEP) or not await _is_active(client, account_id):
            raise AccountNotActiveError("the account takes no members") from None
        stored = await client.model(Member).get(
            Member.account_id.eq(account_id), Member.member_id.eq(member_id), consistent=True
        )
        if stored is not None:
            if (stored.name, stored.email, stored.badge_number) == (wanted.name, wanted.email, wanted.badge_number):
                return stored
            raise MemberIdTakenError("the member id is in use") from None
        match _taken_field(error):
            case "email":
                raise EmailTakenError("the e-mail is taken") from None
            case "badge_number":
                raise BadgeNumberTakenError("the badge number is taken") from None
            case _:
                raise  # a conflict or throttling: `.retryable`
    return wanted


async def change_member_email(client: dynamoxy.Client, account_id: str, member_id: str, email: str) -> Member:
    """Change the e-mail of a member of an active account.

    Raises AccountNotActiveError, MemberNotFoundError or EmailTakenError.
    """
    members = client.model(Member)
    for attempt in range(1, _ATTEMPTS + 1):
        if not await _is_active(client, account_id):
            raise AccountNotActiveError("the account is not active")
        member = await members.get(
            Member.account_id.eq(account_id), Member.member_id.eq(member_id), consistent=True
        )
        if member is None:
            raise MemberNotFoundError("no such member")
        stored_email = member.email
        member.email = email  # normalizes and validates
        if member.email == stored_email:
            return member
        try:
            async with client.transaction() as tx:
                tx.check(Account, Account.account_id.eq(account_id), Account.status == AccountStatus.ACTIVE)
                tx.save(member)
        except dynamoxy.TransactionCanceledError as error:
            if _refused(error, _ACCOUNT_STEP):
                raise AccountNotActiveError("the account is not active") from None
            if _taken_field(error) == "email":
                raise EmailTakenError("the e-mail is taken") from None
            stale = any(isinstance(e, dynamoxy.ConditionalCheckFailedError) for e in error.errors)
            if not stale or attempt == _ATTEMPTS:
                raise
        else:
            return member
    raise AssertionError("unreachable")


async def create_api_key(client: dynamoxy.Client, account_id: str, key_hash: str, name: str) -> ApiKey:
    """Store a key by its SHA-256 hash (64 lower-case hex digits).

    Raises AccountNotActiveError or ApiKeyTakenError.
    """
    wanted = ApiKey(account_id=account_id, key_hash=key_hash, name=name)
    try:
        async with client.transaction() as tx:
            tx.check(Account, Account.account_id.eq(account_id), Account.status == AccountStatus.ACTIVE)
            tx.create(wanted)
            tx.put(ApiKeyRef(account_id=account_id, key_hash=key_hash))
    except dynamoxy.TransactionCanceledError as error:
        if _refused(error, _ACCOUNT_STEP) or not await _is_active(client, account_id):
            raise AccountNotActiveError("the account takes no keys") from None
        stored = await client.model(ApiKey).get(ApiKey.key_hash.eq(key_hash), consistent=True)
        if stored is None:
            raise
        if (stored.account_id, stored.name) == (account_id, name):
            return stored
        raise ApiKeyTakenError("a key with this hash exists") from None
    return wanted


async def look_up_api_key(client: dynamoxy.Client, key_hash: str) -> ApiKey | None:
    """The key with this hash, or None: unknown, or its account is being erased."""
    key = await client.model(ApiKey).get(ApiKey.key_hash.eq(key_hash), consistent=True)
    if key is None or not await _is_active(client, key.account_id):
        return None
    return key
