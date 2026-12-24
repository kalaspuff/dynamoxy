"""The stored items: accounts, payments and their ledger entries."""

from __future__ import annotations

from datetime import datetime
from decimal import Decimal
from typing import Literal

import dynamoxy
from dynamoxy import Attr, field, partition_key, sort_key


class Account(dynamoxy.Model, table="accounts"):
    """An account; its balance never drops below zero."""

    account_id: Attr[str] = partition_key()
    balance: Attr[Decimal] = field(default=Decimal(0), ge=0)


class Payment(dynamoxy.Model, table="payments"):
    """A payment, stored once under its id: the record that makes a repeat safe."""

    payment_id: Attr[str] = partition_key()
    from_account: Attr[str]
    to_account: Attr[str]
    amount: Attr[Decimal] = field(gt=0)
    created_at: Attr[datetime] = dynamoxy.created_at()


class LedgerEntry(dynamoxy.Model, table="ledger_entries"):
    """One side of a payment, in the account it moves money in or out of."""

    account_id: Attr[str] = partition_key()
    entry_id: Attr[str] = sort_key()
    payment_id: Attr[str]
    direction: Attr[Literal["debit", "credit"]]
    amount: Attr[Decimal] = field(gt=0)
    created_at: Attr[datetime] = dynamoxy.created_at()
