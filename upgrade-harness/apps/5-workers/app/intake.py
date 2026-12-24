"""The intake loop: queue messages to claims."""

from __future__ import annotations

import asyncio
import copy
import logging
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from datetime import datetime
from enum import StrEnum

from app.models import Claim, LabelMark, Note
from app.store import Change, ClaimStore

logger = logging.getLogger("claims.intake")

MAX_NOTE = 4000
MAX_NAME = 200


class Kind(StrEnum):
    DOCUMENT = "document"
    CALL = "call"
    NOTE = "note"
    LABEL_SET = "label_set"
    LABEL_REMOVE = "label_remove"


@dataclass(frozen=True, slots=True)
class Message:
    message_id: str  # the same on every delivery
    claim_id: str
    kind: Kind
    at: datetime  # when it happened; aware
    text: str = ""  # of a note
    label: str = ""

    def __post_init__(self) -> None:
        if not self.message_id or len(self.message_id) > MAX_NAME:
            raise ValueError("message_id must have 1 to 200 characters")
        if not self.claim_id:
            raise ValueError("claim_id is empty")
        if self.at.tzinfo is None:
            raise ValueError("at must be aware")
        if len(self.text) > MAX_NOTE:
            raise ValueError("the note is too long")
        if self.kind in (Kind.LABEL_SET, Kind.LABEL_REMOVE) and not 0 < len(self.label) <= MAX_NAME:
            raise ValueError("label must have 1 to 200 characters")


Receive = Callable[[], Awaitable[list[Message]]]
Ack = Callable[[Message], Awaitable[None]]


def change_for(message: Message) -> Change:
    """What the message does to a claim; None when the claim has it already."""

    def apply(claim: Claim) -> Claim | None:
        last = max(claim.last_activity, message.at)
        key = message.message_id
        match message.kind:
            case Kind.DOCUMENT:
                if key in claim.document_ids:
                    return None
                return copy.replace(claim, document_ids=claim.document_ids | {key}, last_activity=last)
            case Kind.CALL:
                if key in claim.call_ids:
                    return None
                return copy.replace(claim, call_ids=claim.call_ids | {key}, last_activity=last)
            case Kind.NOTE:
                if key in claim.notes_by_id:
                    return None
                note = Note(at=message.at, text=message.text)
                return copy.replace(claim, notes_by_id={**claim.notes_by_id, key: note}, last_activity=last)
            case Kind.LABEL_SET | Kind.LABEL_REMOVE:
                old = claim.label_marks.get(message.label)
                if old is not None and (old.at, old.message_id) >= (message.at, key):
                    return None
                mark = LabelMark(present=message.kind is Kind.LABEL_SET, at=message.at, message_id=key)
                marks = {**claim.label_marks, message.label: mark}
                return copy.replace(claim, label_marks=marks, last_activity=last)

    return apply


async def handle_message(store: ClaimStore, message: Message, ack: Ack) -> bool:
    """Stores the message's effect, then acknowledges it. False: left for redelivery."""
    try:
        await store.write(message.claim_id, change_for(message), touch=True)
        await ack(message)
    except Exception as error:
        # The type only: messages of errors and claims hold personal data.
        logger.warning("a message was not handled: %s", type(error).__name__)
        return False
    return True


async def run_intake(
    store: ClaimStore,
    receive: Receive,
    ack: Ack,
    stop: asyncio.Event,
    *,
    concurrency: int = 16,
    retry_delay: float = 1.0,
) -> None:
    slots = asyncio.Semaphore(concurrency)

    async def one(message: Message) -> None:
        async with slots:
            if not stop.is_set():  # else it is delivered again later
                await handle_message(store, message, ack)

    while not stop.is_set():
        receiving = asyncio.ensure_future(receive())
        stopping = asyncio.ensure_future(stop.wait())
        try:
            await asyncio.wait({receiving, stopping}, return_when=asyncio.FIRST_COMPLETED)
        finally:
            stopping.cancel()
            if not receiving.done():
                receiving.cancel()  # nothing acknowledged: the queue delivers it again
        if not receiving.done():
            return
        try:
            messages = receiving.result()
        except Exception as error:
            logger.warning("receiving failed: %s", type(error).__name__)
            await pause(stop, retry_delay)
            continue
        async with asyncio.TaskGroup() as group:
            for message in messages:
                group.create_task(one(message))
        store.evict()
        if messages:
            await asyncio.sleep(0)
        else:  # a receive() that does not wait for messages must not spin
            await pause(stop, 0.1)


async def pause(stop: asyncio.Event, seconds: float) -> None:
    """Sleeps, or returns as soon as stop is set."""
    try:
        async with asyncio.timeout(seconds):
            await stop.wait()
    except TimeoutError:
        pass
