"""Stored models: the claim, the journal of its hourly states and the shift report."""

from __future__ import annotations

import zlib
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from enum import StrEnum

import dynamoxy
from dynamoxy import Attr, Document, field, partition_key, sort_key

SHARDS = 16
JOURNAL_KEPT = timedelta(days=30)


class Status(StrEnum):
    OPEN = "open"
    IN_REVIEW = "in_review"
    APPROVED = "approved"
    REJECTED = "rejected"
    CLOSED = "closed"


class Note(Document):
    at: Attr[datetime]
    text: Attr[str]


class LabelMark(Document):
    """The newest thing said about a label; kept when removed, so an older "set" stays removed."""

    present: Attr[bool]
    at: Attr[datetime]
    message_id: Attr[str]


class Claim(dynamoxy.Model, table="claims"):
    claim_id: Attr[str] = partition_key()
    status: Attr[Status] = field(default=Status.OPEN)
    adjuster: Attr[str | None] = field(default=None)
    estimate: Attr[Decimal | None] = field(default=None)
    notes_by_id: Attr[dict[str, Note]] = field(default_factory=dict)
    label_marks: Attr[dict[str, LabelMark]] = field(default_factory=dict)
    # Ids of the messages counted: a redelivery adds nothing.
    document_ids: Attr[set[str]] = field(default_factory=set)
    call_ids: Attr[set[str]] = field(default_factory=set)
    last_activity: Attr[datetime]
    decisions: Attr[int] = field(default=0)  # decisions of adjusters
    assessments: Attr[int] = field(default=0)  # assessments stored
    version: Attr[str] = dynamoxy.version()

    @property
    def documents_received(self) -> int:
        return len(self.document_ids)

    @property
    def calls_made(self) -> int:
        return len(self.call_ids)

    @property
    def labels(self) -> set[str]:
        return {name for name, mark in self.label_marks.items() if mark.present}

    @property
    def notes(self) -> list[Note]:
        return sorted(self.notes_by_id.values(), key=lambda note: (note.at, note.text))


def hour_key(moment: datetime) -> str:
    """The UTC hour of an aware datetime, such as "2026-12-24T08"."""
    if moment.tzinfo is None:
        raise ValueError("a naive datetime has no hour in UTC")
    return moment.astimezone(UTC).strftime("%Y-%m-%dT%H")


def bucket(hour: str, shard: int) -> str:
    return f"{hour}#{shard:02d}"


class ClaimChange(dynamoxy.Model, table="claim-changes"):
    """The state of a claim after its last write within an hour, stored with that write."""

    bucket: Attr[str] = partition_key()
    claim_id: Attr[str] = sort_key()
    hour: Attr[str]
    status: Attr[Status]
    estimate: Attr[Decimal | None] = field(default=None)
    documents_received: Attr[int]
    calls_made: Attr[int]
    expires_at: Attr[datetime] = dynamoxy.ttl()

    @classmethod
    def of(cls, claim: Claim, now: datetime) -> ClaimChange:
        hour = hour_key(now)
        shard = zlib.crc32(claim.claim_id.encode()) % SHARDS
        return cls(
            bucket=bucket(hour, shard),
            claim_id=claim.claim_id,
            hour=hour,
            status=claim.status,
            estimate=claim.estimate,
            documents_received=claim.documents_received,
            calls_made=claim.calls_made,
            expires_at=now + JOURNAL_KEPT,
        )


class ClaimHistory(dynamoxy.Model, table="claim-history", write_ids=False):
    # Without write ids a rerun of a report writes items equal to the first.
    claim_id: Attr[str] = partition_key()
    hour: Attr[str] = sort_key()
    status: Attr[Status]
    estimate: Attr[Decimal | None] = field(default=None)
    documents_received: Attr[int]
    calls_made: Attr[int]


MODELS = (Claim, ClaimChange, ClaimHistory)
