import re,sys,ast
def load(v):
    d={}
    for l in open(f'/tmp/o/d.gated.{v}'):
        m=re.match(r'(\w+): first=(.*) between=(.*) table=(.*) inst=\{(.*)\} save=(.*) -> (.*)$',l.rstrip())
        if m: d[m[1]]=m.groups()[1:]
        elif l[0] in 'VU' : d[l.split(':')[0]]=l
    return d
R={v:load(v) for v in ('new','main','rel')}
def bad(k,r):
    if isinstance(r,str): return ['raised '+r[:200]]
    f,b,t,i,s,a=r; t=ast.literal_eval(t); a=ast.literal_eval(a)
    i=dict(x.split('=') for x in i.split(', ')); i={k:ast.literal_eval(v) for k,v in i.items()}
    out=[]
    full=lambda t:{'n':t['n'],'note':t.get('note'),'status':t['status']} if t else None
    exp=full(t)
    if exp and k.endswith('_1'): exp=dict(exp,status='mine')
    if s=='ok':
        if exp is None: out.append('save brought it back')
        elif full(a)!=exp: out.append('save changed more/less')
    else: out.append('save refused: '+s[:40])
    if exp and s=='ok' and i!=exp: out.append('instance differs from item')
    return out
from collections import Counter
for k in R['new']:
    n,m,r=(bad(k,R[v][k]) for v in ('new','main','rel'))
    if n and (n!=m or '-a' in sys.argv): print(k,'| new',n,'| main',m,'| rel' ,r if r!=m else '=', '|', *R['new'][k][:4] if not isinstance(R['new'][k],str) else '')
print({v:Counter(bool(bad(k,x)) for k,x in R[v].items()) for v in R})
