"""models of rw2: Plain (nothing), Ver (version), Uni (version + unique template), UniP (unique, no version); 0.8.1's have `extra`, which main's do not declare"""
import sys, dynamoxy as dx; from dynamoxy import Attr, Model, field, partition_key, version, updated_at
OLD=not hasattr(dx.Repository,"rewrite")
def make(name,ver=False,uni=False,hook=False):
    ns={"__module__":__name__,"__annotations__":{"k":Attr[str],"note":Attr[str],"other":Attr[str|None],"tags":Attr[set[str]],"u":Attr[str],"mine":Attr[str|None]},
        "k":partition_key(),"note":field(default="0"),"other":field(default=None),"tags":field(default_factory=set),"u":field(default="u",unique=uni),"mine":field(default=None)}
    def add(n,t,v): ns["__annotations__"][n]=t; ns[n]=v
    if ver: add("ver",Attr[str],version()); add("ua",Attr[__import__("datetime").datetime],updated_at())
    if OLD: add("extra",Attr[str|None],field(default=None))
    if hook:
        async def meanwhile(self): await HOOK[0](self)
        ns["meanwhile"]=dx.before_save(meanwhile)
    return type(Model)(name,(Model,),ns,table=name.removesuffix("H").lower()+"tab")
HOOK=[None]
F={"Plain":{},"Ver":dict(ver=True),"Uni":dict(ver=True,uni=True),"UniP":dict(uni=True)}
MODELS={n:make(n,**f) for n,f in F.items()}
if not OLD: HOOKED={n:make(n+"H",hook=True,**f) for n,f in F.items()}
