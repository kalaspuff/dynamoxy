"""A copy or pickle taken after a cut put: the copy knows nothing of that put. The field is set back on the copy."""
from dc import *
from gated import V, U
CASES.clear()
import itertools
for M, how, plan, follow in itertools.product((U, V), ("copy", "pickle", "same"), ("cancel-applied", "cancel-unsent"), ("save", "update+save")):
    async def f(M=M, how=how, plan=plan, follow=follow):
        net, c, us = client_for(M); await us.create(M(id="u1", note="a")); u = await us.get_or_raise(M.id.eq("u1"))
        u.note = "b"; await do(net, us.save(u), plan)
        w = {"copy": copy.copy, "pickle": lambda x: pickle.loads(pickle.dumps(x)), "same": lambda x: x}[how](u)
        w.note = "a"; r = []
        if "update" in follow: r.append((await plain(us.update(w, M.n.add(1))))[:45]); r.append(w.note)
        r.append((await plain(us.save(w)))[:45]); return r, "stored", table(c, M).get("note"), "wanted a"
    f.__name__ = f"{M.__name__}_{how}_{plan[7:]}_{follow.replace('+', '_')}"; CASES.append(f)
run()
