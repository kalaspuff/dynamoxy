import kinds as K, dynamoxy as dx
def fields(x): return {k:K.canon(getattr(x,k)) for k in dx.schema_of(type(x)).fields}
async def attempt(f):
    try: r=await f; return "ok" if not isinstance(r,(str,int,list,dict)) else r
    except Exception as e: return f"!{type(e).__name__}: {str(e)[:180]}"
