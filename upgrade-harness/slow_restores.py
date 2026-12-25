"""python slow_restores.py LISTEN TARGET MINUTES: MiniStack with what AWS may do to scripts/probe_aws.py's restores. One restore at a time from a backup
(BackupInUseException, as the API reference says), and a restored table CREATING for MINUTES. Everything else is passed on as it is."""
import asyncio, json, sys, time
L, T, M = int(sys.argv[1]), int(sys.argv[2]), float(sys.argv[3]) * 60
backups, tables = {}, {}
def log(*a): print(time.strftime("%H:%M:%S"), *a, flush=True)
async def msg(r):
    h = await r.readuntil(b"\r\n\r\n"); n = 0; op = b""
    for l in h.split(b"\r\n"):
        if l.lower().startswith(b"content-length:"): n = int(l.split(b":")[1])
        if l.lower().startswith(b"x-amz-target:"): op = l.split(b".")[-1].strip()
    return h, (await r.readexactly(n) if n else b""), op.decode()
def answer(code, body):
    b = json.dumps(body).encode(); return b"HTTP/1.1 %d X\r\ncontent-type: application/x-amz-json-1.0\r\nx-amzn-requestid: r\r\ncontent-length: %d\r\n\r\n" % (code, len(b)) + b
def error(code, text): return answer(400, {"__type": "com.amazonaws.dynamodb.v20120810#" + code, "message": text})
async def conn(r, w):
    uw = None
    try:
        ur, uw = await asyncio.open_connection("127.0.0.1", T, limit=2**24)
        while True:
            h, b, op = await msg(r); q = json.loads(b) if b and op in ("RestoreTableFromBackup", "RestoreTableToPointInTime", "DescribeTable", "DeleteTable", "DeleteBackup") else {}; now = time.time(); out = None
            name = q.get("TargetTableName") or q.get("TableName"); arn = q.get("BackupArn")
            if arn and backups.get(arn, 0) > now: out = error("BackupInUseException", "Backup is being used by another operation: " + arn[-20:])
            elif op == "DeleteTable" and tables.get(name, 0) > now: out = error("ResourceInUseException", "Attempt to change a resource which is still in use: Table is being created: " + name)
            if op == "RestoreTableFromBackup" and out is None:  # MiniStack refuses the overrides, DynamoDB may take them all: the longest it can last
                b = json.dumps({"TargetTableName": name, "BackupArn": arn}).encode()
                h = b"\r\n".join(b"content-length: %d" % len(b) if l.lower().startswith(b"content-length:") else l for l in h.split(b"\r\n"))
            if out is None:
                if arn and op.startswith("Restore"): backups[arn] = now + 5   # before the answer: another one may ask meanwhile
                uw.write(h + b); ah, ab, _ = await msg(ur); ok = b" 200 " in ah.split(b"\r\n")[0]
                if ok and op.startswith("RestoreTable"):
                    tables[name] = now + M; log(op, name.split("-", 3)[-1], "accepted")
                    if arn: backups[arn] = now + M
                elif op.startswith("RestoreTable"): log(op, name.split("-", 3)[-1], ab[:200])
                if ok and op == "DescribeTable" and tables.get(name, 0) > now:
                    d = json.loads(ab); d["Table"]["TableStatus"] = "CREATING"; out = answer(200, d)
                else: out = ah + ab
            w.write(out); await w.drain()
    except (asyncio.IncompleteReadError, ConnectionError, OSError): pass
    finally:
        w.close()
        if uw: uw.close()
async def main():
    async with await asyncio.start_server(conn, "127.0.0.1", L, limit=2**24) as s: await s.serve_forever()
asyncio.run(main())
