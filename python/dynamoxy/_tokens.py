"""Which ``ClientRequestToken`` an idempotency token of the application is sent as (ADR 0056)."""

from __future__ import annotations

import time
import uuid

#: DynamoDB remembers a token for ten minutes, from the last time it evaluated a request with it.
WINDOW = 600.0
#: How long after a token was used up the writes of this client go on with the next one. Every other
#: client still sends the token itself, whose ten minutes run since its first request at the
#: earliest: a write that is applied with a later token is protected for what is left of them, nine
#: minutes at least.
CARRY_ON = 60.0
#: Tokens remembered at most, the latest ones. One that is forgotten is refused by DynamoDB.
REMEMBERED = 10_000

_NAMESPACE = uuid.UUID("5f0a3a52-2d5c-5c0b-9d27-6a7b8e1f4c90")


class UsedUpTokens:
    """The tokens whose transaction was canceled for good, and what this client sends in their place.

    DynamoDB keeps the token of a transaction it canceled: another request with it is refused as a
    mismatch, though nothing was written. When the canceled request can never be applied (it required a
    version that the item no longer has), no request with that token can be applied while DynamoDB
    remembers it, so that the write planned again is sent with a token derived from it, and is still
    applied once. A request that was canceled for a condition that may hold later is not such a one: a
    copy of it that another process sends would be applied beside the one with a derived token.
    """

    def __init__(self) -> None:
        self._steps: dict[str, tuple[int, float]] = {}  # by token, the earliest used up first

    def current(self, token: str) -> str:
        """The token to send for ``token``: itself, or the one derived from it since it was used up."""
        step, since = self._steps.get(token, (0, 0.0))
        if not step or time.monotonic() - since > CARRY_ON:
            return token
        return str(uuid.uuid5(_NAMESPACE, f"{step}#{token}"))

    def used_up(self, token: str, sent: str) -> bool:
        """Records that the request ``sent`` for ``token`` can never be applied; whether another token follows."""
        now = time.monotonic()
        step, since = self._steps.get(token, (0, now))
        if step and now - since > WINDOW:
            del self._steps[token]
            step, since = 0, now
        if now - since > CARRY_ON:
            return False
        if sent == self.current(token):  # else another call of this client went on already
            self._steps[token] = (step + 1, since)
            while len(self._steps) > REMEMBERED:
                self._steps.pop(next(iter(self._steps)), None)
        return True
