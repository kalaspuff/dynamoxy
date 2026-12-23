"""worker: python w2.py PORT PREFIX [k=v client options json] < async code ; `out` is printed as JSON"""
import asyncio, json, sys, warnings, faulthandler, textwrap
faulthandler.dump_traceback_later(25,exit=True); warnings.simplefilter("ignore"); sys.path.insert(0,"/tmp/up/h")
import dynamoxy as dx, kinds as K
from w1c import *
NEW=hasattr(dx.Repository,"rewrite")
port,prefix=sys.argv[1:3]; opts=json.loads(sys.argv[3]) if len(sys.argv)>3 else {}
async def main():
    ns=dict(dx=dx,K=K,NEW=NEW,out={},json=json,asyncio=asyncio,fields=fields,attr=dx.attr)
    exec("async def f(c):\n"+textwrap.indent(sys.stdin.read(),"  ")+"\n  return",ns)
    async with dx.Client(endpoint_url=f"http://127.0.0.1:{port}",region="us-east-1",credentials=dx.Credentials("test","test"),table_prefix=prefix,**opts) as c:
        await ns["f"](c)
    print(json.dumps(ns["out"],default=str))
asyncio.run(main())
