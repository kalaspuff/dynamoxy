from dc import *
from astray import astray, U
CASES.clear()
@case
async def one_astray_in_a_list():
    net, c, us, u = await astray(); a, b = U(id="a"), U(id="b")
    r = await plain(us.batch_put([a, u, b])); return r, [i["id"] for i in testing.items(c, U)]
@case
async def one_astray_in_a_writer():
    net, c, us, u = await astray(); a, b = U(id="a"), U(id="b")
    async def f():
        async with c.batch_writer() as w: await w.put(a); await w.put(u); await w.put(b)
    r = await plain(f()); return r, [i["id"] for i in testing.items(c, U)]
run()
