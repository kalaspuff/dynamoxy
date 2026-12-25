"""``constraints.audit()``: what a scan of a table says about a model's unique values.

The scan's order is not fixed (DynamoDB's hash order), so these give it the items in the orders
that matter; ``tests/integration/test_unique_repair.py`` runs whole verifications and repairs.
"""

from __future__ import annotations

import itertools
from typing import Any

import dynamoxy
from dynamoxy import Attr, Model, field, partition_key
from dynamoxy.constraints import UniqueReport, audit


class Named(Model, table="audit", entity="Named"):
    item_id: Attr[str] = partition_key()
    email: Attr[str | None] = field(default=None, unique=True)
    phone: Attr[str | None] = field(default=None, unique=True)


def report_of(*items: dict[str, Any]) -> UniqueReport:
    return audit(dynamoxy.schema_of(Named), items)


def named(item_id: str, **values: Any) -> dict[str, Any]:
    return {"item_id": item_id, "_type": "Named", **values}


def guard(attribute: str, value: str, owner: str | None, *, entity: str = "Named", **changes: Any) -> dict[str, Any]:
    pk = f"_unique#{entity}#{attribute}#{value}"
    item: dict[str, Any] = {"item_id": pk, "_type": "_unique", "_attribute": attribute}
    if owner is not None:
        item["_owner"] = {"item_id": owner}
    return {**item, **changes}


def test_the_owner_of_a_duplicate_is_the_holder_its_guard_names() -> None:
    items = (named("a", email="x"), named("b", email="x"), guard("email", "x", "b"))
    for order in itertools.permutations(items):
        report = report_of(*order)
        (duplicate,) = report.duplicates
        assert (duplicate.owner, len(duplicate.keys)) == ({"item_id": "b"}, 2)
        assert (report.missing, report.orphaned) == ((), ())
    # A guard that names neither holder, or no owner, gives none of them the value.
    for owner in ("c", None):
        assert report_of(items[0], items[1], guard("email", "x", owner)).duplicates[0].owner is None


def test_only_the_models_items_and_guards_count() -> None:
    report = report_of(
        named("a", phone="1"),  # no email: the value after it still counts
        guard("phone", "1", "a"),
        {"item_id": "old", "email": "x"},  # stored without the entity type: not one of the model's
        {"item_id": "other", "_type": "Other", "email": "x"},
        guard("email", "x", "other", entity="Other"),
        guard("email", "x", "other", entity="NamedToo"),
    )
    assert (report.items, report.guards, report.ok) == (1, 1, True)


def test_guards_without_the_attributes_that_describe_them() -> None:
    bare = guard("phone", "1", None)
    del bare["_attribute"]  # by another tool: its key still says which attribute it is for
    unknown = guard("nickname", "a#b", None)
    del unknown["_attribute"]
    report = report_of(named("a", phone="1"), bare, unknown)
    assert [(o.attribute, o.field, o.reason, o.owner, o.holder, o.stored) for o in report.orphaned] == [
        ("phone", "phone", "no owner", None, {"item_id": "a"}, "1"),
        ("nickname", None, "not unique", None, None, None),
    ]


def test_orphaned_guards_say_what_their_owner_holds() -> None:
    # Repairs require that the owner still is as the scan saw it.
    report = report_of(
        named("a", email="new", phone="1"),
        guard("email", "old", "a"),
        guard("email", "new", "a"),
        guard("phone", "1", "gone"),
        guard("nickname", "n", "a"),
    )
    found = {o.key["item_id"].split("#", 2)[2]: (o.reason, o.owner_found, o.owner_value) for o in report.orphaned}
    assert found == {
        "email#old": ("owner changed", True, "new"),
        "phone#1": ("owner missing", False, None),
        "nickname#n": ("not unique", True, None),
    }


def test_each_kind_of_finding_is_not_ok() -> None:
    holder, owned = named("a", email="x"), guard("email", "x", "a")
    assert report_of(holder, owned).ok
    for kind, items in {
        "missing": (holder,),
        "orphaned": (holder, owned, guard("phone", "1", "a")),
        "duplicates": (holder, owned, named("b", email="x")),
        "invalid": (named("a", email=["x"]),),
    }.items():
        report = report_of(*items)
        kinds = ("missing", "orphaned", "duplicates", "invalid")
        assert {name for name in kinds if getattr(report, name)} == {kind}
        assert not report.ok


def test_an_owner_that_is_no_key_of_the_model_owns_nothing() -> None:
    for owner in ({"other_id": "a"}, {"item_id": "a", "more": "b"}, "a"):
        (orphan,) = report_of(named("a", email="x"), guard("email", "x", None, _owner=owner)).orphaned
        assert (orphan.reason, orphan.owner, orphan.holder) == ("no owner", None, {"item_id": "a"})


def test_the_guard_of_an_attribute_that_is_not_unique_says_what_its_owner_holds() -> None:
    # A repair deletes it only while its owner is as the scan saw it.
    (orphan,) = report_of(named("a", nickname="n"), guard("nickname", "n", "a")).orphaned
    assert (orphan.reason, orphan.owner_found, orphan.owner_value) == ("not unique", True, "n")


def test_values_that_do_not_decode_are_reported_as_stored() -> None:
    (missing,) = report_of(named("a", email=5)).missing
    assert (missing.value, missing.stored, missing.key) == (5, 5, {"item_id": "a"})


class Untyped(Model, table="audit-untyped"):
    item_id: Attr[str] = partition_key()
    email: Attr[str | None] = field(default=None, unique=True)


def test_the_items_of_a_model_without_an_entity_are_those_no_other_model_claims() -> None:
    items = ({"item_id": "a", "email": "x"}, {"item_id": "b", "email": "y", "_type": "Unknown"})
    report = audit(dynamoxy.schema_of(Untyped), items)
    assert (report.items, [found.key["item_id"] for found in report.missing]) == (2, ["a", "b"])
