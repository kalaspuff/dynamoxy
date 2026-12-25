"""What instances hold beside their fields: attributes that hooks and the application set, and how two of them compare.

``after_load`` hooks make such attributes of the item. When an instance takes another item, what they made of both is
compared (``Repository._renew_beside``, ADR 0066), also in objects of classes without ``==``.
"""

from __future__ import annotations

import contextlib
import functools
import types
from datetime import date, time, timedelta
from decimal import Decimal
from typing import TYPE_CHECKING, Any, Literal, NamedTuple
from uuid import UUID

from dynamoxy.schema import _copied

if TYPE_CHECKING:
    from collections.abc import Callable, Iterable

    from dynamoxy.schema import ModelSchema

ABSENT: Any = object()
#: Where pydantic keeps what an instance holds beside its fields.
PYDANTIC_BESIDE = ("__pydantic_extra__", "__pydantic_private__")
#: Values that nothing changes in place.
_FIXED = (str, bytes, int, float, complex, Decimal, date, time, timedelta, UUID, type(None))


class Beside(NamedTuple):
    """What an instance holds that is no field. Hooks may use it."""

    attributes: dict[str, Any]
    extra: dict[str, Any]  # what a pydantic model with ``extra="allow"`` was given
    private: dict[str, Any]  # pydantic's private attributes


class HookMade(NamedTuple):
    """What the load of an item gave an instance beside its fields (``ModelState.beside``)."""

    values: Beside | None  # ``None``: not known, as in an unpickled instance
    unsure: frozenset[str] = frozenset()  # the names of what may be of an older item than the instance is
    bare: Beside | None = None  # what it held before the ``after_load`` hooks ran, where that was asked for
    copies: Beside | None = None  # and copies of that, as hooks change it in place

    def at(self, place: int) -> dict[str, Any]:
        """``values[place]``: empty when these are not known."""
        return self.values[place] if self.values is not None else {}

    def made(self, place: int) -> set[str]:
        """The names in ``values[place]`` of what the hooks set, removed or changed in place."""
        now = self.at(place)
        if self.bare is None or self.copies is None:
            return set(now)
        was, copied = self.bare[place], self.copies[place]
        return {
            name
            for name in now.keys() | was.keys()
            if now.get(name, ABSENT) is not was.get(name, ABSENT)
            or not (now[name] is copied[name] or Likeness().alike(now[name], copied[name]))
        }


NOTHING_MADE = HookMade(Beside({}, {}, {}))
#: Where :class:`Beside` has pydantic's private attributes.
PRIVATE = Beside._fields.index("private")


def given_to(schema: ModelSchema, loaded: Any) -> HookMade:
    """What the load that made ``loaded`` gave it (:data:`NOTHING_MADE` without ``after_load`` hooks)."""
    state = schema.state(loaded)
    return state.beside if state is not None and state.beside is not None else NOTHING_MADE


def place_of(instance: Any, place: int) -> dict[str, Any]:
    """The dict of ``instance`` whose values :class:`Beside` has at ``place``."""
    if place == 0:
        return vars(instance)
    name = PYDANTIC_BESIDE[place - 1]
    values: dict[str, Any] | None = getattr(instance, name, None)
    if values is None:
        object.__setattr__(instance, name, values := {})
    return values


def held_beside(schema: ModelSchema, instance: Any) -> Beside:
    """What ``instance`` holds beside its fields now."""
    model, state = type(instance), schema.state(instance)
    attributes = {
        name: value
        for name, value in vars(instance).items()
        if name not in schema.fields
        and (value is None or value is not state)
        and not isinstance(getattr(model, name, None), functools.cached_property)
    }
    extra, private = (dict(getattr(instance, name, None) or {}) for name in PYDANTIC_BESIDE)
    return Beside(attributes, extra, private)


def copies_of(beside: Beside) -> Beside:
    """Copies of the values of ``beside``; those that cannot be copied stay themselves."""
    return Beside(*({name: _copied(value) for name, value in values.items()} for values in beside))


def is_fixed(value: Any) -> bool:
    """Whether nothing changes ``value`` in place."""
    return isinstance(value, _FIXED)


class Likeness:
    """Compares objects of any kind: by ``==``, and by their contents where that does not call them equal.

    A class without ``==`` calls no two objects equal. Their contents are what ``pickle`` and ``copy`` would take.
    ``selves``: the loads of one instance. An object that refers to its instance is like one that refers to another.
    """

    def __init__(self, selves: Iterable[Any] = ()) -> None:
        self._selves = frozenset(id(one) for one in selves if one is not None)
        self._met: dict[tuple[int, int], tuple[Any, Any]] = {}  # keeps them alive, as ids are used again

    def alike(self, one: Any, other: Any, again: Any = ABSENT) -> bool:
        """Whether ``one`` is like ``other``.

        ``again``: what is made once more just as ``other`` was. Where these two differ, as a time or a random id does,
        or cannot be compared, ``one`` may differ too.
        """
        try:
            return self._alike(one, other, again)
        except RecursionError:
            return False

    def _alike(self, one: Any, other: Any, again: Any) -> bool:
        if one is other or (id(one) in self._selves and id(other) in self._selves):
            return True
        if (id(one), id(other)) in self._met:
            return True  # under way: they refer to themselves
        with contextlib.suppress(Exception):  # of the application's class
            if one == other:
                return True
        self._met[id(one), id(other)] = one, other
        parts, others = _parts(one), _parts(other)
        if again is not ABSENT:
            made = _parts(again)
            if others is None or made is None or type(other) is not type(again) or others.keys() != made.keys():
                opaque = is_fixed(other) or type(other).__eq__ is object.__eq__
                return opaque and not Likeness().alike(other, again)
        else:
            made = None
        like = (
            type(one) is type(other)
            and parts is not None
            and others is not None
            and parts.keys() == others.keys()
            and all(self._alike(parts[name], others[name], made[name] if made else ABSENT) for name in parts)
        )
        if not like:
            del self._met[id(one), id(other)]
        return like


def _parts(value: Any) -> dict[Any, Any] | None:
    """What ``value`` consists of, by place, or ``None`` when it does not tell."""
    kind = type(value)
    if kind is dict:
        return value
    if kind in (list, tuple):
        return dict(enumerate(value))
    if is_fixed(value) or kind in (set, frozenset) or isinstance(value, (type, types.ModuleType)):
        return None
    try:
        reduced = value.__reduce_ex__(4)
        if isinstance(reduced, str):
            return None
        made, arguments, state, members, items = (*reduced, None, None, None)[:5]
        return {
            "made": made,
            "arguments": arguments,
            "state": state,
            "members": None if members is None else list(members),
            "items": None if items is None else dict(items),
        }
    except Exception:  # noqa: BLE001 - it cannot be pickled, or its class raises
        return None


class Renewal:
    """An instance takes over what ``after_load`` hooks made of another item beside its fields (ADR 0066)."""

    def __init__(self, instance: Any, held: Beside, noted: HookMade | None, loaded: Any, given: HookMade) -> None:
        """``held`` by ``instance``, which the load of its item gave what is ``noted``; ``given`` to ``loaded``."""
        self._instance = instance
        self._held = held
        self._last = noted.values if noted is not None else None  # ``None``: not known, or no hook ran on it yet
        self._unsure = noted.unsure if noted is not None else frozenset[str]()
        self._given = given
        self._loads = [instance, loaded]
        self._before: list[HookMade] = []  # what loads of the item that the instance holds gave

    def renew(self, load_again: Callable[[], tuple[HookMade, Any]], *, whole: bool) -> HookMade:
        """Sets the attributes, and returns what is to be noted of them.

        ``load_again`` loads the item that the instance holds. ``whole``: nothing is kept of what the hooks make.
        """
        self._load_again = load_again
        values, unsure = Beside({}, {}, {}), set[str]()
        for place, held in enumerate(self._held):
            given = self._given.at(place)
            made = self._given.made(place)
            for name in made | held.keys():
                if name not in made and not self._made_before(place, name):
                    continue
                now = given.get(name, ABSENT)
                does = "takes" if whole or name not in held else self._decide(place, name, held[name], now)
                if does == "unsure" or (does == "keeps" and name in self._unsure):
                    unsure.add(name)
                if does == "takes":
                    if now is ABSENT:
                        place_of(self._instance, place).pop(name, None)
                    else:
                        now = _of_instance(now, self._loads[1], self._instance)
                        place_of(self._instance, place)[name] = now
                if now is not ABSENT:
                    values[place][name] = now
        return HookMade(values, frozenset(unsure))

    def _load_before(self, time: int = 0) -> HookMade:
        """What the first or second load of the item that the instance holds gave."""
        while len(self._before) <= time:
            given, loaded = self._load_again()
            self._before.append(given)
            self._loads.append(loaded)
        return self._before[time]

    def _alike(self, one: Any, other: Any, again: Any = ABSENT) -> bool:
        return Likeness(self._loads).alike(one, other, again)

    def _made_before(self, place: int, name: str) -> bool:
        """Whether the hooks made what the instance holds, or may have, of its item, and nothing of the new one."""
        if name in self._unsure:
            return True
        if self._last is not None and name not in self._last[place]:
            return False
        if self._alike(self._held[place][name], self._given.at(place).get(name, ABSENT)):
            return False
        return name in self._load_before().made(place)

    def _decide(self, place: int, name: str, mine: Any, now: Any) -> Literal["equal", "keeps", "takes", "unsure"]:
        """What becomes of ``mine`` when the hooks make ``now`` of the new item."""
        if self._alike(mine, now):
            return "equal"
        last = self._last[place] if self._last is not None else None
        # Whether it was not assigned since, as far as that is known.
        given = name not in self._unsure and (last is None or mine is last.get(name, ABSENT))
        if last is not None and given and is_fixed(mine):
            return "takes"
        before = self._load_before()
        was = before.at(place).get(name, ABSENT)
        if self._alike(was, now):
            return "keeps"
        if self._alike(mine, was) or (given and last is None and self._is_bare(place, name, mine)):
            return "takes"
        again = self._load_before(1).at(place).get(name, ABSENT)
        if given and self._alike(mine, was, again):
            return "takes"  # it differs only where any two loads do
        return "keeps" if _parts(was) is not None and self._alike(now, was, again) else "unsure"

    def _is_bare(self, place: int, name: str, mine: Any) -> bool:
        """Whether ``mine`` is what an instance has before any hook ran, such as a default: it was never read."""
        bare = (one.copies[place].get(name, ABSENT) for one in (*self._before, self._given) if one.copies is not None)
        return any(self._alike(mine, value) for value in bare if value is not ABSENT)


def _of_instance(value: Any, loaded: Any, instance: Any) -> Any:
    """``value``, which a hook made of ``loaded``, for ``instance``: what refers to the one refers to the other."""
    if value is loaded:
        return instance
    if isinstance(value, types.MethodType) and value.__self__ is loaded:
        return types.MethodType(value.__func__, instance)
    members = value if type(value) is dict else getattr(value, "__dict__", None)
    if type(members) is dict:
        for name in [name for name, member in members.items() if member is loaded]:
            members[name] = instance
    return value
