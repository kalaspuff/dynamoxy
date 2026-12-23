"""rnd.py N SEED OUT : random items encoded and decoded offline; one line a case, for a diff between versions"""
import sys,random,json,warnings; warnings.simplefilter("ignore"); sys.path.insert(0,"/tmp/up/h")
import kinds as K, dynamoxy as dx, uuid
from datetime import *; from decimal import Decimal as D
n,seed,out=int(sys.argv[1]),int(sys.argv[2]),open(sys.argv[3],"w"); r=random.Random(seed)
CH="ab#|!é☃\x00 \U0001F600.\"'\\"
s=lambda:"".join(r.choice(CH) for _ in range(r.randrange(5)))
i=lambda:r.choice([0,1,-1,r.randrange(-10**6,10**6),r.randrange(-10**38,10**38),10**r.randrange(120)])
def dec(): return r.choice([D(i()),D(r.randrange(-10**9,10**9)).scaleb(r.randrange(-60,60)),D("0.00"),D("-0"),D("1E+5"),D("1.500"),D(str(r.random()))])
fl=lambda:r.choice([r.random(),float(r.randrange(100)),r.uniform(-1e30,1e30),1e-100*r.random(),-0.0,1e22,123456789012345678.0])
b=lambda:bytes(r.randrange(256) for _ in range(r.randrange(4)))
def dt(): return (datetime(1,1,2,tzinfo=UTC)+timedelta(seconds=r.randrange(315_500_000_000),microseconds=r.choice([0,1,999999,r.randrange(10**6)]))).astimezone(r.choice([UTC,timezone(timedelta(minutes=r.randrange(-700,700)))]))
da=lambda:date.fromordinal(r.randrange(1,3652059)); td=lambda:timedelta(days=r.randrange(-10**5,10**5),microseconds=r.randrange(10**6))
u=lambda:uuid.UUID(int=r.getrandbits(128)); L=lambda f,k=3:[f() for _ in range(r.randrange(k))]
def anyv(d=0): return r.choice([s,i,dec,b,lambda:None,lambda:True,lambda:L(lambda:anyv(d+1)) if d<3 else 1,lambda:{s():anyv(d+1) for _ in range(r.randrange(3))} if d<3 else 1,lambda:set(L(s)) or 1,lambda:set(L(i)) or 1])()
def js(d=0): return r.choice([s,i,fl,lambda:None,lambda:False,lambda:L(lambda:js(d+1)) if d<3 else 1,lambda:{s():js(d+1) for _ in range(r.randrange(3))} if d<3 else 1])()
inner=lambda:K.Inner(n=i(),d=r.choice([None,dec()]),when=r.choice([None,dt()]),tags=set(L(s)))
def al(): return K.All,dict(s=s(),i=i(),f=fl(),dec=dec(),b=r.random()<.5,by=b(),dt=dt(),dtz=dt(),dte=dt(),dtm=dt(),day=da(),td=td(),uid=u(),color=r.choice([None,*K.Color]),level=r.choice([None,*K.Level]),any_=anyv() or 0,fany=js() or 0,js=js(),jc=r.choice([None,{s():js()}]),
 ls=L(s),lf=L(fl),lo=L(lambda:r.choice([None,i()])),ldt=L(dt),tup=tuple(L(i)),ss=set(L(s)),si=set(L(i)),sd=set(L(dec)),sb=frozenset(L(b)),su=set(L(u)),sday=set(L(da)),m={s():i() for _ in range(2)},ma={s():anyv() for _ in range(2)},mm={s():{s():L(dec)}},un=r.choice([None,s(),i(),dec()]),doc=r.choice([None,K.Outer(inner=inner(),many=L(inner),by={s():inner()})]),exp=dt(),pk=s() or "x",sk=i())
def od(): return K.Ord,dict(cid=s().replace("#","") or "c",oid=r.randrange(10**7),placed=dt(),status=r.choice([None,*K.Color]),amount=dec())
def pm(): return K.P,dict(pid=s() or "p",num=r.randrange(9999),handle=s().replace("!","") or "h",ALI=s(),stored=i(),addr=r.choice([None,K.Addr(street=s(),at=r.choice([None,dt()]),zips=L(i),tags=set(L(s)))]),free=r.choice([None,K.Free(a=i(),x=js())]),tags=r.choice([None,K.Tags(L(s))]),credit=dec(),fs=frozenset(L(i)),color=r.choice([None,*K.Color]),js=r.choice([None,{s():js()}]),anyv=anyv() or 0,exp=dt())
def srt(v):
    if isinstance(v,dict): return {k:srt(x) for k,x in sorted(v.items())}
    if isinstance(v,(set,frozenset)): return ["SET"]+sorted((srt(x) for x in v),key=str)
    return [srt(x) for x in v] if isinstance(v,(list,tuple)) else f"{type(v).__name__}:{v!r}"
for c in range(n):
    m,kw=r.choice([al,al,od,pm])(); 
    try:
        x=m(**kw); it=x.to_item(); [it.pop(k,0) for k in("ver","ca","ua")]; res=json.dumps(srt(it))
        try: back={k:v for k,v in ((k,K.canon(getattr(m.from_item(x.to_item()),k))) for k in dx.schema_of(m).fields) if k not in("ver","ca","ua")}
        except Exception as e: back=f"!{type(e).__name__} {str(e)[:150]}"
        out.write(json.dumps([c,m.__name__,res,back])+"\n")
    except Exception as e: out.write(json.dumps([c,m.__name__,"!"+type(e).__name__,str(e)[:300]])+"\n")
