import json,time,statistics,sys
from pathlib import Path
sys.path.insert(0,'/app/realtime/jobs')
from rt_logic import decode
p=Path('/out'); raw=[x for x in (p/'ods.jsonl').read_text().splitlines() if x.strip()]; assert raw
# Current topology decodes once for timestamp, once for key, once for cleaning.
def base(x):
    e,_,_=decode(x); timestamp=e['feed_updated_at']*1000 if e else 0
    e,_,_=decode(x); key=e['station_id'] if e else '__invalid__'
    return timestamp,key,decode(x)
def candidate(x):
    e,d,err=decode(x)
    return (e['feed_updated_at']*1000 if e else 0,e['station_id'] if e else '__invalid__',(e,d,err))
assert all(base(x)==candidate(x) for x in raw)
results=[]
for name,fn in [('baseline',base),('candidate',candidate),('candidate',candidate),('baseline',base)]:
    t=time.perf_counter()
    for x in raw:fn(x)
    sec=time.perf_counter()-t; results.append(dict(mode=name,seconds=sec,records=len(raw),records_per_second=len(raw)/sec)); print('[BENCH] decode',name,round(sec,3),flush=True)
(p/'clean_results.json').write_text(json.dumps(results,indent=2))
