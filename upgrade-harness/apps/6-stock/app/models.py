"""Models of the stock service: stock per warehouse and article, orders, deliveries and articles."""

from __future__ import annotations

from typing import Literal

import dynamoxy
from dynamoxy import Attr, Document, Model, field, partition_key, sort_key

OrderStatus = Literal["reserved", "shipped", "released"]


class Stock(Model, table="stock"):
    """Quantities of one article in one warehouse.

    ``available`` is always ``on_hand - reserved``; every write changes the three together, in
    one item update or transaction, so a condition on ``available`` keeps ``reserved`` within
    ``on_hand`` without comparing two attributes.
    """

    warehouse: Attr[str] = partition_key()
    article: Attr[str] = sort_key()
    on_hand: Attr[int] = field(default=0)
    reserved: Attr[int] = field(default=0)
    available: Attr[int] = field(default=0)


class OrderLine(Document):
    """One line of an order: a quantity of an article from one warehouse."""

    warehouse: Attr[str]
    article: Attr[str]
    quantity: Attr[int]


class Order(Model, table="orders"):
    """An order whose lines are reserved; the status moves on once, to shipped or released."""

    order_id: Attr[str] = partition_key()
    status: Attr[OrderStatus] = field(default="reserved")
    lines: Attr[list[OrderLine]] = field(default_factory=list)


class Delivery(Model, table="deliveries"):
    """One line of a delivery, as imported from the nightly file; one delivery id per line."""

    delivery_id: Attr[str] = partition_key()
    warehouse: Attr[str] = field(min_length=1)
    article: Attr[str] = field(min_length=1)
    quantity: Attr[int] = field(ge=1)
    supplier_text: Attr[str] = field(default="")


class DeliveryApplied(Model, table="delivery_applied"):
    """The marker that a delivery was added to the stock: one item per delivery id."""

    delivery_id: Attr[str] = partition_key()
    warehouse: Attr[str]
    article: Attr[str]
    quantity: Attr[int]


class Article(Model, table="articles"):
    """An article of a supplier. EAN codes and supplier references are unique across all articles."""

    article_id: Attr[str] = partition_key()
    supplier_id: Attr[str]
    ean: Attr[str] = field(unique=True, pattern=r"[0-9]{8,14}")
    supplier_ref: Attr[str] = field(unique=True, min_length=1)
    name: Attr[str] = field(default="")

    by_supplier = dynamoxy.GlobalIndex(partition_key="supplier_id", sort_key="article_id")
