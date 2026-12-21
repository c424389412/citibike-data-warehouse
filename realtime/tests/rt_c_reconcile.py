import collections,datetime,json,math,sys
from pathlib import Path
p=Path(sys.argv[1])
def lines(name):return [json.loads(x) for x in (p/name).read_text().splitlines() if x.strip()]
dwd=lines('dwd.jsonl'); assert dwd
keys=[(x['station_id'],x['event_ms']) for x in dwd]
assert len(keys)==len(set(keys)), 'Duplicate DWD station/time'
assert len({x['event_id'] for x in dwd})==len(dwd),'Duplicate DWD event id'
latest={}
for x in dwd:
    if x['station_id'] not in latest or x['event_ms']>latest[x['station_id']]['event_ms']:latest[x['station_id']]=x
mysql=lines('latest.jsonl'); assert len(mysql)==len(latest)
def eq(a,b):
    if a is None or b is None:return a is b
    if isinstance(a,(int,float)) and isinstance(b,(int,float)):return math.isclose(a,b,rel_tol=1e-8,abs_tol=1e-8)
    return a==b
for r in mysql:
    x=latest[r['station_id']]
    for k,v in r.items():assert eq(v,x[k]),(r['station_id'],k,v,x[k])
print('[CHECK] Latest full rows matched:',len(mysql))
for m in (5,15):
    buckets=collections.defaultdict(list)
    for x in dwd:buckets[(x['event_ms']//(m*60000)*(m*60000),x['region_id'])].append(x)
    rows=lines(f'window{m}.jsonl'); assert rows
    seen=set()
    for r in rows:
        t=int(datetime.datetime.fromisoformat(r['window_start']).replace(tzinfo=datetime.timezone.utc).timestamp()*1000)
        key=(t,r['region_id']); assert key not in seen; seen.add(key)
        assert int(datetime.datetime.fromisoformat(r['window_end']).replace(tzinfo=datetime.timezone.utc).timestamp()*1000)==t+m*60000
        xs=buckets[key]; assert xs
        changes=[x['delta_bikes'] for x in xs if x['delta_bikes'] is not None]
        expected=dict(samples=len(xs),stations=len({x['station_id'] for x in xs}),avg_bikes=sum(x['bikes'] for x in xs)/len(xs),avg_docks=sum(x['docks'] for x in xs)/len(xs),empty_samples=sum(x['risk']=='EMPTY' for x in xs),full_samples=sum(x['risk']=='FULL' for x in xs),stale_samples=sum(bool(x['stale']) for x in xs),unknown_dimension_samples=sum(not x['metadata_known'] for x in xs),net_inventory_change=sum(changes) if changes else None,change_samples=len(changes))
        for k,v in expected.items():assert eq(r[k],v),(m,key,k,r[k],v)
    missing=set(buckets)-seen
    # Check all archive buckets strictly before the most recent published window; the tail may remain open.
    latest_start=max(t for t,_ in seen)
    assert not any(t<latest_start for t,_ in missing),(m,'missing older windows',missing)
    print('[CHECK]',m,'minute rows:',len(rows),'samples:',sum(r['samples'] for r in rows),'unpublished tail buckets:',len(missing))
print('[SUCCESS] DWD archive and MySQL row-level reconciliation passed')
