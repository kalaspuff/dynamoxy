"""How two objects that hooks made compare, also those of classes without ``==`` (``dynamoxy._beside``)."""

from __future__ import annotations

import itertools
import threading
from datetime import UTC, datetime
from typing import Any

import pytest

from dynamoxy._beside import ABSENT, Likeness


class Box:
    many: list[Any]
    child: Any

    def __init__(self, **members: Any) -> None:
        vars(self).update(members)


class Slotted:
    __slots__ = ("text",)

    def __init__(self, text: str) -> None:
        self.text = text


class Raising(Box):
    def __eq__(self, other: object) -> bool:
        raise RuntimeError("not now")

    __hash__ = None  # type: ignore[assignment]


def alike(one: Any, other: Any, again: Any = ABSENT) -> bool:
    return Likeness().alike(one, other, again)


@pytest.mark.parametrize(
    "make",
    [
        lambda text: Box(text=text),
        lambda text: Box(inner=[Box(text=text)], by={"a": Slotted(text)}),
        lambda text: Raising(text=text),
        lambda text: [Box(text=text), 1],
        lambda text: {"a": (Slotted(text),)},
        lambda text: iter([text]),
    ],
)
def test_the_contents_decide(make: Any) -> None:
    assert alike(make("a"), make("a"))
    assert not alike(make("a"), make("b"))
    assert not alike(make("a"), make("b"), make("b"))


def test_what_does_not_tell_its_contents_is_not_alike() -> None:
    assert not alike(threading.Lock(), threading.Lock())
    assert not alike(Box(), Slotted("a"))
    assert not alike(Box(a=1), Box(b=1))
    assert not alike({1, Box()}, {1, Box()})


def test_what_two_loads_make_differently_says_nothing() -> None:
    ticks = itertools.count()

    def made(text: str) -> Box:
        return Box(text=text, at=next(ticks), lock=threading.Lock(), many=[Box(at=datetime.now(UTC))])

    was, again = made("a"), made("a")
    assert alike(made("a"), was, again)
    assert not alike(made("b"), was, again)
    longer = made("a")
    longer.many.append(1)
    assert not alike(longer, was, again), "a change is one next to such a value too"


def test_objects_that_refer_to_themselves_or_to_their_instance() -> None:
    def ring(text: str) -> Box:
        box = Box(text=text)
        box.child = Box(parent=box)
        return box

    assert alike(ring("a"), ring("a"))
    assert not alike(ring("a"), ring("b"))
    one, other = Box(raw="a"), Box(raw="b")
    assert not alike(Box(of=one), Box(of=other))
    assert Likeness((one, other)).alike(Box(of=one), Box(of=other))
    assert not Likeness((one, None)).alike(Box(of=one), Box(of=None)), "a load that failed"


def test_contents_too_deep_to_compare_are_not_alike() -> None:
    def deep(text: str) -> Any:
        value: Any = Box(text=text)
        for _ in range(20_000):
            value = Box(of=value)
        return value

    assert not alike(deep("a"), deep("b"))
