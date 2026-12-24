"""Every order of one and two cut writes of one instance, then a field set back, then save() or put(): is it stored?

    PYTHONPATH=<version>/python:. python matrix.py

One task, nothing else writes: an answered save() stores what the instance held when it was called.
"""
import os, sys
sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), "findings"))
from common import *
import itertools
async def main():
  for model in (User, Versioned):
    bad=[]; n=0
    for start in ("loaded","made"):
      for seq in itertools.chain(itertools.product(("save","put","set","upd","tok","patch"),repeat=1),itertools.product(("save","put","set","upd","tok","patch"),repeat=2)):
        for end in ("save","put"):
          net, client, users = setup(model)
          user = model(id="u1", note="first")
          if start=="loaded": await users.create(user)
          skip=False
          for i,k in enumerate(seq):
            v="v%d"%i
            c={"save":lambda:users.save(user),"put":lambda:users.put(user),"set":lambda:users.update(user,model.note.set(v)),
               "upd":lambda:users.update(user,model.n.add(1)),"tok":lambda:users.update(user,model.note.set(v),token="t%d"%i),"patch":lambda:users.patch(user,{"note":v},fields=[model.note])}[k]
            if k in("save","put"): user.note=v if start=="loaded" or i else "first"
            try: await cut(net,c())
            except dynamoxy.DynamoxyError as e: skip=type(e).__name__; break
          user.note="first" if user.note!="first" else "back"; want=user.note
          if skip: continue
          n+=1
          how=await outcome(getattr(users,end)(user))
          got=testing.items(client,model)
          if how=="answered" and (not got or got[0].get("note")!=want): bad.append((start,*seq,end,got[0].get("note")))
    print(model.__name__,n,"cases, wrong:",len(bad)); [print("  ",b) for b in bad]
run(main)
