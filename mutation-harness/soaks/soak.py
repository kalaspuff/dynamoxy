import sys, time, random, collections, logging, os
sys.path.insert(0, os.getcwd()); logging.disable(logging.CRITICAL)
from tests import loops
from tests.integration.test_hostile_network import shared
r=random.Random(int(sys.argv[1])); end=time.time()+float(sys.argv[2]); n=bad=0; c=collections.Counter()
while time.time()<end:
    n+=1; seed=str(r.randrange(10**9)); steps=r.choice((3,6,12)); rate=r.choice((.1,.25,.45)); breaks=r.random()<.5
    v=loops.run_alone(shared(seed,steps,rate,c,breaks=breaks))
    if v: bad+=1; print(seed,steps,rate,breaks,v[:2],flush=True)
print("rounds",n,"bad",bad,dict(c))
