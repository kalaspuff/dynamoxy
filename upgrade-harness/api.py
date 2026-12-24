import dynamoxy as d, inspect, json, dynamoxy.testing, dynamoxy.streams
out={}
for n in ("Model","PydanticModel","Document","Client","Repository","Transaction","BatchWriter","Collection","Query","Scan","Table","Path","FieldPath"):
    o=getattr(d,n,None)
    if o is None:
        import dynamoxy.batch,dynamoxy.collection,dynamoxy.table; o=next((getattr(m,n) for m in(d.batch,d.collection,d.table,d.query,d.expressions,d.transactions) if hasattr(m,n)),None)
    if o is None: continue
    for a in dir(o):
        if a.startswith("_") and a!="__init__": continue
        try: s=str(inspect.signature(getattr(o,a)))
        except Exception: s=""
        out[f"{n}.{a}"]=s
for a in d.__all__:
    x=getattr(d,a); 
    try: out[a]=str(inspect.signature(x))
    except Exception: out[a]=""
out["events"]=[e.value for e in d.EventKind]
for a in dir(d.testing):
    if not a.startswith("_"):
        try: out["testing."+a]=str(inspect.signature(getattr(d.testing,a)))
        except Exception: out["testing."+a]=""
print(json.dumps(out))
