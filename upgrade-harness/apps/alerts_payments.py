import sys,os,asyncio,time,logging,pathlib,tempfile; sys.path[:0]=["/tmp/apps/4-ecs","/tmp/fz/cs"]
import credential_sources as C, dynamoxy
from app import api, health, lifecycle as L; from app.settings import Settings
logging.disable(50)
for k in list(os.environ):
    if k.startswith("AWS_"): del os.environ[k]
async def main():
    aws=C.FakeAws(24.0); db=C.FakeDynamoDB(); env=C.Environment(os.environ.__setitem__,pathlib.Path(tempfile.mkdtemp()),aws); env.use_container()
    t0=time.monotonic(); T=lambda:round(time.monotonic()-t0,1); pages=[]
    cl=dynamoxy.Client(region="eu-west-1",endpoint_url=db.url)
    rt=await L.start(Settings(probe_interval_s=1,critical_left_s=7,probe_grace_s=3,alert_tick_s=.2),page=lambda s,t:pages.append((T(),s,t)),client=cl)
    print("started",T()); aws.mode="down"; last=None
    while T()<42:
        h=(health.liveness(rt).status,health.readiness(rt).status)
        if h!=last: print(T(),"live/ready",h,health.readiness(rt).reasons); last=h
        if T()>31: aws.mode="ok"
        if 26<T()<27:
            t=time.monotonic(); r=await api.post_payment_request(rt,{"payment_id":"p","from_account":"a","to_account":"b","amount":"1"}); print("payment",r.status,round(time.monotonic()-t,2))
        await asyncio.sleep(.2)
    for p in pages: print(p)
    t=time.monotonic(); print(await L.stop(rt),round(time.monotonic()-t,2)); aws.close(); db.close()
asyncio.run(main())
