import json, os, xml.etree.ElementTree as E
d={}
for c in E.parse("/tmp/mut/j3.xml").iter("testcase"):
    p=c.get("classname").split("."); i=next(i for i in range(len(p),0,-1) if os.path.exists("/tmp/mut/repo3/"+"/".join(p[:i])+".py"))
    d["/".join(p[:i])+".py::"+"::".join([*p[i:],c.get("name")])]=float(c.get("time"))
json.dump(d,open("/tmp/mut/dur3.json","w")); print(len(d))
