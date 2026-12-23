exec(open("/tmp/up/h/part2.py").read().split("# ---- tokens")[0].replace("*K.MODELS","K.Cust,K.U,K.Ord,K.P"))
import kinds as K
py("old",'''
await c.model(K.Cust).create(K.Cust(cid="a#b",email="e@x")); await c.model(K.Cust).create(K.Cust(cid="ok"))
await c.model(K.U).create(K.U(uid="1",email="x#y")); await c.model(K.U).create(K.U(uid="2",email="xy"))
await c.model(K.P).create(K.P(pid="1",handle="h!h")); await c.model(K.P).create(K.P(pid="2",handle="hh"))
''')
print(py("new",'''
async def audit(c,*models):
    refused=[]
    for model in models:
        def check(x): 
            return None
        async for item in c.model(model).scan():
            try: item.validate() if hasattr(item,"to_dict") else None; dx.schema_of(model).validate(item) if hasattr(dx.schema_of(model),"validate") else None
            except dx.ValidationError as e: refused.append((model.__name__,item.primary_key(),[x.field if hasattr(x,"field") else str(x) for x in e.errors]))
    return refused
out["audit"]=await audit(c,K.Cust,K.U,K.P)
from dynamoxy import testing
'''))
