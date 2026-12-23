"""The shop's tables: one table for customers and orders, one for accounts, one for audit plans."""

from __future__ import annotations

import enum
from datetime import datetime
from decimal import Decimal
from typing import Annotated

import dynamoxy
from dynamoxy import Attr, GlobalIndex, Model, created_at, field, partition_key, sort_key, ttl, updated_at, version
from pydantic import BaseModel, Field


class OrderStatus(enum.StrEnum):
    NEW = "new"
    PAID = "paid"


class Customer(Model, table="shop", entity="Customer"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="PROFILE")
    customer_id: Attr[str]
    tenant: Attr[str]
    email: Attr[str] = field(unique=True)
    tenant_email: Attr[str] = field(template="{tenant}#{email}")
    name: Attr[str]
    version: Attr[str] = version()


class Order(Model, table="shop", entity="Order"):
    pk: Attr[str] = partition_key(template="CUSTOMER#{customer_id}")
    sk: Attr[str] = sort_key(template="ORDER#{order_id}")
    customer_id: Attr[str]
    order_id: Attr[str]
    total: Attr[Decimal] = field(ge=0)
    status: Attr[OrderStatus] = field(default=OrderStatus.NEW)
    placed_at: Attr[datetime] = created_at()
    updated_at: Attr[datetime] = updated_at()
    gsi1pk: Attr[str] = field(template="STATUS#{status}")
    gsi1sk: Attr[str] = field(template="{placed_at}")
    by_status = GlobalIndex("gsi1", partition_key=gsi1pk, sort_key=gsi1sk)


class Session(Model, table="sessions"):
    session_id: Attr[str] = partition_key()
    user: Attr[str]
    expires_at: Attr[datetime] = ttl()


class Counter(Model, table="counters"):
    name: Attr[str] = partition_key()
    value: Attr[int] = field(default=0)


class Visit(BaseModel):
    page: str
    at: datetime = Field(default_factory=datetime.now)


class Account(dynamoxy.PydanticModel, table="accounts"):
    account_id: Annotated[str, dynamoxy.PartitionKey()]
    balance: Decimal = Decimal(0)
    visits: list[Visit] = []
    version: Annotated[str | None, dynamoxy.Version()] = None


class Plan(Model, table="plans", entity=dynamoxy.SortKeyPrefix("plan#")):
    owner: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    title: Attr[str] = field(default="")


class PlanStep(Model, table="plans", entity=dynamoxy.SortKeyPrefix("plan#step#")):
    owner: Attr[str] = partition_key()
    sk: Attr[str] = sort_key()
    text: Attr[str] = field(default="")


ALL = (Customer, Order, Session, Counter, Account, Plan, PlanStep)
