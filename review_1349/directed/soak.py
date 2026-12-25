import sys, time, collections, random, logging, asyncio, os
logging.disable(logging.CRITICAL)
sys.path[:0] = ["/tmp/new"]
import dynamoxy; assert dynamoxy.__file__.startswith("/tmp/new/")
from dynamoxy import testing
from tests.hostile_workload import run_shared, BOARDS
async def one(seed, steps, rate):
    async with testing.memory_client(tables=BOARDS, retry=dynamoxy.RetryPolicy.none()) as c, testing.memory_client(store=c.store) as d:
        return (await run_shared(c, d, seed=seed, steps=steps, rate=rate)).violations
first, secs = int(sys.argv[1]), float(sys.argv[2]); end = time.monotonic() + secs; n = 0; found = 0
loop = asyncio.new_event_loop()
while time.monotonic() < end:
    seed = str(first + n); steps = (3, 4, 6, 8, 12, 16)[n % 6]; rate = (0.1, 0.25, 0.45)[n // 6 % 3]; n += 1
    v = loop.run_until_complete(one(seed, steps, rate))
    if v: found += 1; print(seed, steps, rate, v[:2], flush=True)
print("rounds", n, "findings", found)
