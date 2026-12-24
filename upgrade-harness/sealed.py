"""python sealed.py PORT : sealed cursors and segment cursors, pages alternating between the versions"""
import sys; exec(open("/tmp/up/h/part2.py").read().split("base,alt,alt2,nn=")[0].rsplit("with ThreadPoolExecutor",1)[0].replace('for v,a,b,d in ThreadPoolExecutor(2).map(tok,[("old",1),("new",2)]):','for v,a,b,d in []:'))
s={v:{"cursor_secret":"x"*40} for v in("old","new")}
with ThreadPoolExecutor(4) as ex: r=list(ex.map(lambda o:walk(o,s),[["old"],["old","new"],["new","old"],["new"]]))
print("pages",{n:len(x["seen"]) for n,x in r[0].items()})
for n in r[0]:
    for name,o in zip(("old,new","new,old","new"),r[1:]):
        if o[n].get("err") or o[n]["seen"]!=r[0][n]["seen"]: print("DIFFERENT",n,name,o[n])
print("compared",len(r[0]),"reads")
