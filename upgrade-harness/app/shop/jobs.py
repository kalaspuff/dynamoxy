"""Batch jobs: an export that continues where it stopped, and imports."""

from __future__ import annotations

import json
from pathlib import Path

import dynamoxy
from dynamoxy import Client

from shop.models import Counter, Session


async def export_sessions(client: Client, segment: int, state: Path, pages: int = 1) -> list[str]:
    """Exports up to ``pages`` pages of one of two segments; the cursors are kept in a file."""
    cursors: dict[str, str] = json.loads(state.read_text()) if state.exists() else {}
    scan = client.model(Session).scan().segment(segment, 2).page_size(5)
    if str(segment) in cursors:
        scan = scan.after(cursors[str(segment)])
    exported: list[str] = []
    async for page in scan.pages():
        exported += [session.session_id for session in page.items]
        pages -= 1
        if page.cursor is not None:
            cursors[str(segment)] = page.cursor
        if pages == 0:
            break
    state.write_text(json.dumps(cursors))
    return exported


async def import_sessions(client: Client, sessions: list[Session]) -> int:
    try:
        await client.model(Session).batch_put(sessions)
    except dynamoxy.UnprocessedItemsError as error:
        return len(sessions) - len(error.unprocessed)
    return len(sessions)


async def bump(client: Client, name: str, event_id: str) -> None:
    tx = client.transaction(token=event_id)
    tx.update(Counter.key(name), Counter.value.add(1), upsert=True)
    try:
        await tx.commit()
    except dynamoxy.TransactionCanceledError as error:
        raise RuntimeError("retry the message") from error
