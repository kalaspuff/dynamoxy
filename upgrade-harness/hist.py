"""hist.py PORT KEY [PREFIX] : where an item's history (its table's stream) counts and holds something else"""
import boto3,sys,collections
port,key=sys.argv[1:3]; kw=dict(endpoint_url=f"http://127.0.0.1:{port}",region_name="us-east-1",aws_access_key_id="test",aws_secret_access_key="test")
db,st=boto3.client("dynamodb",**kw),boto3.client("dynamodbstreams",**kw)
for t in [t for p in db.get_paginator("list_tables").paginate() for t in p["TableNames"] if t.endswith("-v") and (len(sys.argv)<4 or t.startswith(sys.argv[3]))]:
    arn=db.describe_table(TableName=t)["Table"].get("LatestStreamArn")
    if not arn: continue
    seq=[]
    for sh in st.describe_stream(StreamArn=arn)["StreamDescription"]["Shards"]:
        it=st.get_shard_iterator(StreamArn=arn,ShardId=sh["ShardId"],ShardIteratorType="TRIM_HORIZON")["ShardIterator"]
        while it:
            r=st.get_records(ShardIterator=it,Limit=1000); it=r.get("NextShardIterator") if r["Records"] else None
            seq+=[x["dynamodb"]["NewImage"] for x in r["Records"] if x["dynamodb"].get("NewImage",{}).get("vid",{}).get("S")==key]
    have=lambda i:set(i.get("ops",{}).get("SS",[])); hits=[n for n in range(1,len(seq)) if int(seq[n]["n"]["N"])-int(seq[n-1]["n"]["N"])!=len(have(seq[n])-have(seq[n-1])) or have(seq[n-1])-have(seq[n])]
    print(t,len(seq),"records, odd steps",hits)
    for h in hits[:3]:
        for n in range(max(1,h-4),min(len(seq),h+3)):
            p=have(seq[n-1]); im=seq[n]; print("  *" if n==h else "   ",n,"+",sorted(have(im)-p),"-",sorted(p-have(im)),"n",im["n"]["N"],"ver",im["ver"]["S"][-12:],"wid",im.get("_wid",{}).get("S"),"note",im.get("note",{}).get("S"),im["email"]["S"],im["ua"]["S"][-16:])
