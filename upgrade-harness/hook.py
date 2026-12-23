exec(open("/tmp/up/h/part2.py").read().split("# ---- tokens")[0].replace("*K.MODELS","K.Rest"))
C='''
from dynamoxy import testing
seen=[]
m=testing.memory_client(); await m.create_tables(K.Rest); o=testing.memory_client(); await o.create_tables(K.Rest)
async def h(e):
    try: seen.append("client of the request" if dx.current_client() is m else "other")
    except Exception as x: seen.append(type(x).__name__)
m.on("request.retry")(h)
testing.inject_fault(m,operation="PutItem",error="throttling",times=1)
with dx.use(m):
    await K.Rest.create(pid="a",sk="b"); await asyncio.sleep(.1)
out["hook of a core event sees"]=seen
'''
for v in("old","new"): print(v,py(v,C))
