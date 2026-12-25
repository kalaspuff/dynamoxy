"""STRESS=delay|serial, STRESS_SEED: random delays around each call of a client, or one call at a time, the same task's first."""
import asyncio, os, random, re, weakref
import pytest
from dynamoxy.client import Client
MODE = os.environ.get("STRESS", ""); rnd = random.Random(int(os.environ.get("STRESS_SEED", "0")))
NEW = set(__import__("pathlib").Path("/tmp/mut/newtests").read_text().split())
def pytest_collection_modifyitems(config, items):
    keep = [i for i in items if i.originalname in NEW]
    config.hook.pytest_deselected(items=[i for i in items if i.originalname not in NEW]); items[:] = keep
real = Client._perform
SCALE = float(os.environ.get("STRESS_MAX", "0.02"))
async def delayed(self, *a, **k):
    await asyncio.sleep(rnd.random() ** 4 * SCALE)
    try: return await real(self, *a, **k)
    finally: await asyncio.sleep(rnd.random() ** 4 * SCALE)
class Turn:
    def __init__(s): s.waiting = []; s.busy = False; s.last = None
keep = set()
turns = weakref.WeakKeyDictionary()
async def serial(self, *a, **k):
    loop = asyncio.get_running_loop(); t = turns.setdefault(loop, Turn()); me = asyncio.current_task(); f = loop.create_future()
    t.waiting.append((me, f))
    async def pick():
        t.busy = True
        for _ in range(30): await asyncio.sleep(0)   # the task served last may come back with its next call
        t.waiting = [w for w in t.waiting if not w[1].done()]
        if not t.waiting: t.busy = False; return
        w = next((w for w in t.waiting if w[0] is t.last), None) or t.waiting[rnd.randrange(len(t.waiting))]
        t.waiting.remove(w); t.last = w[0]; w[1].set_result(None)
    if not t.busy: await pick()
    try: await f
    except asyncio.CancelledError:
        if f.done() and not f.cancelled(): await asyncio.shield(pick())
        raise
    try: return await real(self, *a, **k)
    finally: keep.add(p := loop.create_task(pick())); p.add_done_callback(keep.discard)
if MODE == "delay": Client._perform = delayed
if MODE == "serial": Client._perform = serial
