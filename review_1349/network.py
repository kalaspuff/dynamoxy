"""A network between dynamoxy and its in-memory DynamoDB that cuts calls, and knows what was applied.

It is a middleware, so it uses the public API only. Each write request gets a plan: answer now, answer late, be
cut (cancelled, or an unknown outcome) before it was applied, after it, or while it is still under way: such a
request reaches the table when release() lets it.
"""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from typing import Any

import dynamoxy

WRITES = {"PutItem", "UpdateItem", "DeleteItem", "TransactWriteItems", "BatchWriteItem"}


@dataclass
class Cut:
    """One request that was sent: what became of it."""

    plan: str
    method: str
    applied: bool = False
    refused: bool = False
    under_way: asyncio.Event | None = None
    done: asyncio.Event = field(default_factory=asyncio.Event)
    owner: Any = None
    params: Any = None


class Network:
    def __init__(self) -> None:
        self.plans: list[str] = []  # the plans of the next writes, first one first
        self.reads: list[str] = []  # the plans of the next reads
        self.sent: list[Cut] = []  # every write request since clear()
        self.waiting: list[Cut] = []  # those that are under way
        self.tasks: set[asyncio.Task[Any]] = set()
        self.owner: Any = None
        self.read_plans: list[str] = []

    def clear(self) -> None:
        self.plans, self.reads, self.sent, self.read_plans = [], [], [], []

    async def release(self, cut: Cut) -> None:
        """Lets a request that is under way reach the table."""
        self.waiting.remove(cut)
        assert cut.under_way is not None
        cut.under_way.set()
        await cut.done.wait()

    async def _send(self, cut: Cut, request: Any, call_next: Any) -> Any:
        try:
            response = await call_next(request)
        except BaseException:
            cut.refused = True
            raise
        else:
            cut.applied = True
            return response
        finally:
            cut.done.set()

    async def __call__(self, request: dynamoxy.Request, call_next: Any) -> Any:
        if request.operation not in WRITES:
            plan = self.reads.pop(0) if self.reads else "ok"
            self.read_plans.append(plan)
            if plan == "fail":
                raise dynamoxy.InternalServerError("the read failed")
            if plan == "cancel":
                raise asyncio.CancelledError
            if plan == "slow":
                for _ in range(3):
                    await asyncio.sleep(0)
            response = await call_next(request)
            if plan == "stale":
                for _ in range(5):
                    await asyncio.sleep(0)
            return response
        plan = self.plans.pop(0) if self.plans else "ok"
        cut = Cut(plan, request.operation, owner=self.owner, params=request.params)
        self.sent.append(cut)
        if plan == "throttle":
            cut.done.set()
            raise dynamoxy.ThrottlingError("throttled")
        if plan in ("cancel-unsent", "lost-unsent"):
            cut.done.set()
        elif plan in ("cancel-later", "lost-later"):
            cut.under_way = asyncio.Event()
            self.waiting.append(cut)

            async def later() -> None:
                assert cut.under_way is not None
                await cut.under_way.wait()
                try:
                    await self._send(cut, request, call_next)
                except dynamoxy.DynamoxyError:
                    pass

            task = asyncio.create_task(later())
            self.tasks.add(task)
            task.add_done_callback(self.tasks.discard)
        else:
            if plan == "slow":
                for _ in range(4):
                    await asyncio.sleep(0)
            try:
                response = await self._send(cut, request, call_next)
            except dynamoxy.DynamoxyError:
                if plan == "ok" or plan in ("slow", "late"):
                    raise
                if plan == "cancel-once-applied":  # a refused attempt is answered; the next one of the call is cut
                    self.plans.insert(0, plan)
                    raise
                # The answer that refused it is lost as well.
            else:
                if plan == "late":
                    for _ in range(6):
                        await asyncio.sleep(0)
                if plan in ("ok", "slow", "late"):
                    return response
        if plan.startswith("cancel"):
            raise asyncio.CancelledError
        raise dynamoxy.WriteOutcomeUnknownError("the answer was lost")
