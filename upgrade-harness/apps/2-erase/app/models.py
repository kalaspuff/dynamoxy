"""The stored items. All share one table; an account's items share one partition."""

from datetime import datetime
from enum import StrEnum

from dynamoxy import Attr, Model, created_at, field, partition_key, sort_key, version

_ID = r"[A-Za-z0-9_-]{1,64}"


def _email(value: str) -> str:
    normalized = value.strip().lower()
    local, at, domain = normalized.partition("@")
    if not (local and at and domain) or "@" in domain or any(c.isspace() for c in normalized):
        raise ValueError("not an e-mail address")
    return normalized


def _subdomain(value: str) -> str:
    return value.strip().lower()


def _badge(value: str | None) -> str | None:
    if value is None:
        return None
    normalized = value.strip()
    if not normalized:
        raise ValueError("a badge number cannot be blank")
    return normalized


class AccountStatus(StrEnum):
    ACTIVE = "active"
    ERASING = "erasing"


class Account(Model, table="workspace", entity="Account"):
    pk: Attr[str] = partition_key(template="ACCOUNT#{account_id}")
    sk: Attr[str] = sort_key(template="PROFILE")
    account_id: Attr[str] = field(pattern=_ID, immutable=True)
    name: Attr[str] = field(min_length=1, max_length=200)
    subdomain: Attr[str] = field(unique=True, validators=(_subdomain,), min_length=1, max_length=63)
    billing_email: Attr[str] = field(unique=True, validators=(_email,), max_length=320)
    status: Attr[AccountStatus] = field(default=AccountStatus.ACTIVE)
    created_at: Attr[datetime] = created_at()


class Member(Model, table="workspace", entity="Member"):
    pk: Attr[str] = partition_key(template="ACCOUNT#{account_id}")
    sk: Attr[str] = sort_key(template="MEMBER#{member_id}")
    account_id: Attr[str] = field(pattern=_ID, immutable=True)
    member_id: Attr[str] = field(pattern=_ID, immutable=True)
    name: Attr[str] = field(min_length=1, max_length=200)
    email: Attr[str] = field(unique=True, validators=(_email,), max_length=320)
    badge_number: Attr[str | None] = field(default=None, unique=True, validators=(_badge,), max_length=64)
    version: Attr[str] = version()


class ApiKey(Model, table="workspace", entity="ApiKey"):
    """A key, stored under its hash: the lookup is a strongly consistent read."""

    pk: Attr[str] = partition_key(template="APIKEY#{key_hash}")
    sk: Attr[str] = sort_key(template="APIKEY")
    key_hash: Attr[str] = field(pattern=r"[0-9a-f]{64}", immutable=True)
    account_id: Attr[str] = field(pattern=_ID, immutable=True)
    name: Attr[str] = field(min_length=1, max_length=200)
    created_at: Attr[datetime] = created_at()


class ApiKeyRef(Model, table="workspace", entity="ApiKeyRef"):
    """The account's list of its keys, written and deleted with the key."""

    pk: Attr[str] = partition_key(template="ACCOUNT#{account_id}")
    sk: Attr[str] = sort_key(template="KEY#{key_hash}")
    account_id: Attr[str] = field(pattern=_ID, immutable=True)
    key_hash: Attr[str] = field(pattern=r"[0-9a-f]{64}", immutable=True)


class ErasureJob(Model, table="workspace", entity="ErasureJob"):
    """The record of an account's erasure; it outlives the account."""

    pk: Attr[str] = partition_key(template="ERASURE#{account_id}")
    sk: Attr[str] = sort_key(template="JOB")
    account_id: Attr[str] = field(pattern=_ID, immutable=True)
    members_total: Attr[int] = field(ge=0, immutable=True)
    api_keys_total: Attr[int] = field(ge=0, immutable=True)
    completed: Attr[bool] = field(default=False)
    stopped_by: Attr[str | None] = field(default=None)


class ErasureIssue(Model, table="workspace", entity="ErasureIssue"):
    """One item that the latest run could not erase."""

    pk: Attr[str] = partition_key(template="ERASURE#{account_id}")
    sk: Attr[str] = sort_key(template="ISSUE#{kind}#{item_id}")
    account_id: Attr[str] = field(pattern=_ID)
    kind: Attr[str]
    item_id: Attr[str]
    reason: Attr[str]


MODELS = (Account, Member, ApiKey, ApiKeyRef, ErasureJob, ErasureIssue)
