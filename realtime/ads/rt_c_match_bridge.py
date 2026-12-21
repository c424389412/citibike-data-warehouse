import json, math, sys, unicodedata
from pathlib import Path
from collections import defaultdict, Counter

def norm(s):
    return ''.join(c for c in unicodedata.normalize('NFKC',s or '').casefold() if c.isalnum())
def distance(a,b):
    if any(x[k] is None for x in (a,b) for k in ('lat','lon')): return math.inf
    lat1,lat2=map(math.radians,(a['lat'],b['lat']))
    dlat=lat2-lat1; dlon=math.radians(b['lon']-a['lon'])
    z=math.sin(dlat/2)**2+math.cos(lat1)*math.cos(lat2)*math.sin(dlon/2)**2
    return 6371008.8*2*math.asin(math.sqrt(min(1,max(0,z))))
def match(cur,hist):
    ids={r['id']:r for r in hist}; names=defaultdict(list)
    for r in hist:
        if norm(r['name']): names[norm(r['name'])].append(r)
    candidates={}; reverse=defaultdict(list)
    for r in cur:
        same=ids.get(r['id']); opts=[]
        if same is not None:
            d=distance(r,same)
            if d<=200: opts=[(same['id'],'EXACT_ID',d)]
        else:
            for h in names.get(norm(r['name']),[]):
                d=distance(r,h)
                if d<=200: opts.append((h['id'],'NAME_AND_LOCATION',d))
        candidates[r['id']]=opts
        for hid,_,_ in opts: reverse[hid].append(r['id'])
    out=[]; audit=[]
    for r in cur:
        opts=candidates[r['id']]
        if len(opts)==1 and len(reverse[opts[0][0]])==1:
            hid,method,d=opts[0]; out.append((r['id'],hid,method,d))
        else: audit.append({'station':r,'reason':'AMBIGUOUS' if opts else 'NO_VERIFIED_CANDIDATE','candidates':opts})
    return out,audit

def main():
    p=Path(sys.argv[1]); read=lambda name:[json.loads(s) for s in (p/name).read_text().splitlines() if s.strip()]
    c,h=read('current.jsonl'),read('history.jsonl')
    assert c and h and len({r['id'] for r in c})==len(c) and len({r['id'] for r in h})==len(h)
    print('[CHECK] ID samples:',[r['id'] for r in c[:5]],[r['id'] for r in h[:5]])
    out,audit=match(c,h)
    (p/'match_audit.json').write_text(json.dumps({'matches':out,'unmatched':audit},ensure_ascii=False,indent=2))
    print('[CHECK] match methods:',dict(Counter(r[2] for r in out)), 'unmatched:',len(audit))
    assert out,'No reliable matches; inspect match_audit.json'
    def q(s): return "CONVERT(X'"+s.encode().hex()+"' USING utf8mb4)"
    sql=['CREATE TABLE IF NOT EXISTS bike_dw.rt_station_history_bridge (station_id VARCHAR(128) PRIMARY KEY, history_station_id VARCHAR(128) NOT NULL UNIQUE, match_method VARCHAR(32) NOT NULL, distance_m DOUBLE NOT NULL) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_bin;', 'START TRANSACTION; DELETE FROM bike_dw.rt_station_history_bridge;']
    for i in range(0,len(out),100):
        sql.append('INSERT INTO bike_dw.rt_station_history_bridge VALUES '+','.join('('+','.join([q(a),q(b),q(m),str(d)])+')' for a,b,m,d in out[i:i+100])+';')
    sql.append('COMMIT;'); (p/'bridge.sql').write_text('\n'.join(sql)+'\n')
if __name__=='__main__': main()
