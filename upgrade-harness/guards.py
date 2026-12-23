import subprocess,sys,json; exec(open("/tmp/up/h/part2.py").read().split("# ---- tokens")[0].replace("*K.MODELS",""+"K.U"))
py("old",'''
for i in range(6): await c.model(K.U).create(K.U(uid=f"{i}",email=f"a{i}"))
for i in range(6): await c.model(K.U).update(K.U.key(f"{i}"),K.U.email.set(f"b{i}"))   # combo's guard stays C#t#a, C#t#b is not reserved
''')
V='''
r=await c.model(K.U).verify_unique(); out["v"]=[r.items,r.guards,len(r.missing),len(r.orphaned),len(r.duplicates)]
'''
print("0.8.1 updated 6 addresses: items, guards, missing, orphaned, duplicates",py("new",V))
print(py("new",'''
from w1c import attempt
R=c.model(K.U)
async def L(k): return (await R.batch_get([R.key(k)]))[0]
x=await L("0"); x.note="n"; out["save, same address"]=await attempt(x.save())
x=await L("1"); x.email="c1"; out["save, new address"]=await attempt(x.save())
x=await L("2"); out["update address"]=await attempt(x.update(K.U.email.set("c2")))
x=await L("3"); out["delete"]=await attempt(x.delete())
x=await L("4"); out["patch"]=await attempt(R.patch(x,{"email":"c4"},fields=dx.ALL_FIELDS))
out["another item takes the freed address a5"]=await attempt(R.create(K.U(uid="n",email="a5")))
out["another item takes the used address b5"]=await attempt(R.create(K.U(uid="n",email="b5")))
'''),py("new",V))
print("repair",py("new","r=await c.model(K.U).repair_unique(); out['r']=str(r)[:300]"),py("old",V))
