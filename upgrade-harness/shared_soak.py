"""python shared_soak.py CHECKOUT FIRST SECONDS: the rounds of shared() in tests/integration/test_hostile_network.py over more seeds (tasks that
share instances, cut calls, repeated tokens, broken connections; ADR 0066). About 40 rounds a second for each process. bad 0; a finding is new since #541."""
import asyncio, collections, os, random, sys, time
root, first, secs = sys.argv[1], int(sys.argv[2]), float(sys.argv[3]); sys.path[:0] = [root, root + "/python"]; os.chdir(root)
import dynamoxy; assert dynamoxy.__file__.startswith(root + "/")
from tests.integration.test_hostile_network import shared
out = os.dup(1); os.dup2(os.open(os.devnull, os.O_WRONLY), 1); os.dup2(os.open(os.devnull, os.O_WRONLY), 2)   # what dynamoxy logs
say = lambda t: os.write(out, (t + "\n").encode())
async def main():
    end = time.time() + secs; n = bad = 0; ended = collections.Counter()
    while time.time() < end:
        seed = first + n; n += 1; r = random.Random(seed); steps, rate, breaks = r.choice((3, 4, 6, 8, 12, 16)), r.choice((.1, .25, .45)), r.random() < .4
        try: v = list(await shared(str(seed), steps, rate, ended, breaks=breaks))
        except Exception as e: v = [f"{type(e).__name__}: {e}"]
        if v: bad += 1; say(f"shared({str(seed)!r}, {steps}, {rate}, breaks={breaks}): {str(v[:2])[:400]}")
    say(f"from {first}: {n} rounds {dict(ended)}, bad {bad}")
asyncio.run(main())
