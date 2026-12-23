exec(open("/tmp/up/h/part2.py").read().split("# ---- tokens")[0].replace("*K.MODELS","K.Rest"))
OLD='''
class R1(dx.Model, table="plans"):   # the application's older model, with a field the new one dropped
    pid: dx.Attr[str]=dx.partition_key(); sk: dx.Attr[str]=dx.sort_key(); note: dx.Attr[str|None]=dx.field(default=None); extra: dx.Attr[str|None]=dx.field(default=None)
'''
py("old","for i in 'abc': await c.model(K.Rest).create(K.Rest(pid=i,sk='s'))")
code={"tx":OLD+"await c.transaction().update({'pid':'a','sk':'s'},attr(R1.extra).set('x'),model=R1).commit()",
"batch":OLD+"x=(await c.model(R1).batch_get([{'pid':'b','sk':'s'}]))[0]; x.extra='x'; await c.model(R1).batch_put([x])",
"update":OLD+"await c.model(R1).update({'pid':'c','sk':'s'},attr(R1.extra).set('x'))"}
import sys
print(py("new",f'''
import subprocess
code={dict(zip("abc",code.values()))!r}; done=set()
async def f(x):
    if x.pid not in done:
        done.add(x.pid); await asyncio.to_thread(lambda: subprocess.run(["/tmp/up/old/bin/python","/tmp/up/h/w2.py","{PORT}",c.table_prefix],input=code[x.pid],text=True,check=True,capture_output=True))
    x.note="rewritten"; return x
class Rest2(dx.Model, table="plans"):
    pid: dx.Attr[str]=dx.partition_key(); sk: dx.Attr[str]=dx.sort_key(); note: dx.Attr[str|None]=dx.field(default=None)
await c.model(Rest2).rewrite(f)
for k in "abc": out[k]=str(await c.table("plans").get({{"pid":k,"sk":"s"}}))
'''))
