import asyncio, sys, re, io, contextlib
import dynamoxy
from dynamoxy import *
from dynamoxy.testing import memory_client
src=open('/home/agent/workspace/CHANGELOG.md').read(); s=src[src.index('### Ambiguous key'):src.index('### Known bugs in 0.11.0')]
blocks=re.findall(r'```python\n(.*?)```',s,re.S)+[ '\n'.join(l[2:] for l in b.splitlines()) for b in re.findall(r'\n  ```python\n(.*?)  ```',s,re.S)]
class Bad(Model, table="bad"):
    tenant_id: Attr[str]; user_id: Attr[str]
    pk: Attr[str]=partition_key(template="T{tenant_id}U{user_id}")
class Num(Model, table="num"):
    tenant_id: Attr[str]=field(pattern="[0-9]+"); user_id: Attr[str]
    pk: Attr[str]=partition_key(template="T{tenant_id}U{user_id}")
class Uid(Model, table="uid"):
    a: Attr[str]; b: Attr[str]
    pk: Attr[str]=partition_key(template="A#{a}#B#{b}")
o=io.StringIO()
with contextlib.redirect_stdout(o): exec(blocks[0],{})
print("check prints:",o.getvalue()[:400]); print("models named:", [n for n in("Bad","Num","Uid") if n+"." in o.getvalue() or n+":" in o.getvalue()])
class Member0(Model, table="mem"):
    tenant_id: Attr[str]; user_id: Attr[str]; role: Attr[str]=field(default="r")
    pk: Attr[str]=partition_key(template=KeyTemplate("T{tenant_id}U{user_id}",allow_ambiguous=True))
class Member(Model, table="mem"):
    tenant_id: Attr[str]; user_id: Attr[str]; role: Attr[str]=field(default="r")
    pk: Attr[str]=partition_key(template="T#{tenant_id}#U#{user_id}")
async def main():
    async with memory_client(tables=(Member0,)) as client:
        await client.model(Member0).batch_put([Member0(tenant_id=str(i),user_id=str(j),role=f"{i}{j}") for i in range(4) for j in range(5)])
        members=client.model(Member)
        mv=[b for b in re.split(r'```python\n|```',s) if 'tx.create(new)' in b][0]
        import textwrap; code="async def mig(members,client):\n"+textwrap.indent(textwrap.dedent(mv if not mv.startswith('  ') else mv),'    ')
        ns=dict(Member=Member,dynamoxy=dynamoxy); exec(code,ns); await ns['mig'](members,client); await ns['mig'](members,client)
        xs=await members.scan().all(); print("moved",len(xs),{x.pk for x in xs}=={f"T#{i}#U#{j}" for i in range(4) for j in range(5)}, all(x.role==x.tenant_id+x.user_id for x in xs))
asyncio.run(main())
