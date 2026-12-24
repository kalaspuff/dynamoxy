"""Listings go on past a stored item that does not decode, and say so."""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

import dynamoxy

logger = logging.getLogger(__name__)


@dataclass(frozen=True)
class BrokenItem:
    """A stored item that could not be read: its keys and what is wrong."""

    pk: str
    sk: str
    problem: str


def broken_item(error: dynamoxy.ItemDecodeError, item: Mapping[str, Any]) -> BrokenItem:
    problem = "; ".join(f"{e.path}: {e.message}" for e in error.errors)
    return BrokenItem(pk=str(item.get("pk")), sk=str(item.get("sk")), problem=problem)


def log_broken(error: dynamoxy.ItemDecodeError, item: dict[str, Any]) -> None:
    """Decode error handler of listings. Logs no key or value: they may name people."""
    fields = ", ".join(e.path for e in error.errors)
    logger.warning("left out a stored item that does not decode (%s)", fields)
