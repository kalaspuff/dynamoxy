from __future__ import annotations

from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal

import pytest

import dynamoxy
from app.assessment import Estimate
from app.intake import Kind, Message
from app.models import MODELS, Claim, Status
from app.store import ClaimStore
from dynamoxy import testing

T0 = datetime(2026, 12, 24, 8, 30, tzinfo=UTC)


@pytest.fixture
def client() -> Iterator[dynamoxy.Client]:
    yield testing.memory_client(tables=MODELS)


class Clock:
    def __init__(self) -> None:
        self.time = T0
        self.seconds = 0.0

    def now(self) -> datetime:
        return self.time

    def monotonic(self) -> float:
        return self.seconds


@pytest.fixture
def clock() -> Clock:
    return Clock()


@pytest.fixture
def store(client: dynamoxy.Client, clock: Clock) -> ClaimStore:
    return ClaimStore(client, now=clock.now, monotonic=clock.monotonic, backoff=0.001)


class Queue:
    def __init__(self, *messages: Message) -> None:
        self.messages = list(messages)
        self.acked: list[str] = []

    async def receive(self) -> list[Message]:
        batch, self.messages = self.messages[:10], self.messages[10:]
        return batch

    async def ack(self, message: Message) -> None:
        self.acked.append(message.message_id)


def message(
    number: int, kind: Kind = Kind.DOCUMENT, *, claim: str = "c1", label: str = "", text: str = "", later: int = 0
) -> Message:
    return Message(f"m{number}", claim, kind, T0 + timedelta(seconds=later), text=text, label=label)


async def estimator(claim: Claim) -> Estimate:
    return Estimate(Decimal(100 * (1 + claim.documents_received)), Status.IN_REVIEW)


async def stored(client: dynamoxy.Client, claim_id: str = "c1") -> Claim:
    return await client.model(Claim).get_or_raise(Claim.claim_id.eq(claim_id), consistent=True)
