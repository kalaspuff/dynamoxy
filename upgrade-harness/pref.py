exec(open("/tmp/up/h/part2.py").read().split("# ---- tokens")[0].replace("*K.MODELS","K.Round,K.RoundLine"))
print(py("old","from w1c import attempt\nout['r']=await attempt(c.model(K.Round).create(K.Round(pid='a',sk='round#line#1',number=7)))"))
print(py("new","""
from w1c import attempt
from dynamoxy import F
out['read']=str(await c.model(K.Round).get({'pid':'a','sk':'round#line#1'})); out['write']=await attempt(c.model(K.Round).create(K.Round(pid='a',sk='round#line#2')))
t=c.table('plans'); found=await t.scan().filter(F('sk').begins_with('round#line#')).all()
"""))
