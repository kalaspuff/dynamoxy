"""lossy proxy: python proxy.py LISTEN TARGET P ; drops the answer of a share P of the requests"""
import asyncio, random, sys
L,T,P=int(sys.argv[1]),int(sys.argv[2]),float(sys.argv[3])
async def msg(r):
    h=await r.readuntil(b"\r\n\r\n"); n=0
    for l in h.split(b"\r\n"):
        if l.lower().startswith(b"content-length:"): n=int(l.split(b":")[1])
    return h+(await r.readexactly(n) if n else b"")
async def conn(r,w):
    up=None
    try:
        ur,uw=up=await asyncio.open_connection("127.0.0.1",T)
        while True:
            q=await msg(r); uw.write(q); a=await msg(ur)
            if random.random()<P and any(x in q for x in(b".PutItem",b".UpdateItem",b".DeleteItem",b".TransactWrite",b".BatchWrite")): break
            w.write(a); await w.drain()
    except (asyncio.IncompleteReadError,ConnectionError,OSError): pass
    finally:
        w.close()
        if up: up[1].close()
async def main():
    s=await asyncio.start_server(conn,"127.0.0.1",L,limit=2**24)
    async with s: await s.serve_forever()
asyncio.run(main())
