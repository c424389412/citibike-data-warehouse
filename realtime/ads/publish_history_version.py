"""Generate one MySQL transaction for verified history profiles and bridge rows."""
import json,sys,math,re
from pathlib import Path
from rt_c_match_bridge import match
COLS=['station_id','representative_name','median_lat','median_lng','observed_days','total_departures','total_arrivals','total_flow','avg_departures_per_observed_day','flow_level','balance_type','peak_flow_pattern','analysis_start','analysis_end','batch_id']

def val(v):
    if v is None:return 'NULL'
    if isinstance(v,(int,float)):
        if not math.isfinite(v):raise ValueError('Non-finite numeric value')
        return str(v)
    return "CONVERT(X'"+str(v).encode().hex()+"' USING utf8mb4)"

def build(rows,current,manifest, *, monotonic=False):
    batch=manifest['snapshot']
    if not re.fullmatch(r'b[0-9]{4}(0[1-9]|1[0-2])(?:_[a-z0-9]+)?',batch) or len(batch)>24:raise ValueError('Invalid batch')
    if not rows or len(rows)!=int(manifest['snapshot_tables']['bike_dw.ads_station_profile_'+batch]) or len({r['station_id'] for r in rows})!=len(rows):raise ValueError('History scope mismatch')
    for r in rows:
        if r['analysis_start']!=manifest['analysis_start'] or r['analysis_end']!=manifest['analysis_end'] or r['observed_days']<=0 or r['total_departures']+r['total_arrivals']!=r['total_flow']:raise ValueError('History profile mismatch')
    if not current or len({r['id'] for r in current})!=len(current):raise ValueError('Invalid realtime scope')
    history=[dict(id=r['station_id'],name=r['representative_name'],lat=r['median_lat'],lon=r['median_lng']) for r in rows]
    links,audit=match(current,history)
    if not links:raise ValueError('No reliable bridge matches')
    sql=["SET SESSION sql_mode=CONCAT_WS(',',NULLIF(@@sql_mode,''),'STRICT_ALL_TABLES');", 'CREATE TEMPORARY TABLE bike_dw.history_publish_guard (ok INT NOT NULL);', 'START TRANSACTION;', 'DELETE FROM bike_dw.rt_station_history_bridge;', 'DELETE FROM bike_dw.rt_history_profile;']
    if monotonic:
        # Lock history rows and guard against publishing an older analysis interval.
        # Check BEFORE deletion, within the same transaction.
        sql=sql[:3]+['SELECT station_id FROM bike_dw.rt_history_profile FOR UPDATE;',
            'INSERT INTO bike_dw.history_publish_guard SELECT IF((COUNT(*)=0 OR MAX(analysis_end) <= '+val(manifest['analysis_end'])+'),1,NULL) FROM bike_dw.rt_history_profile;']+sql[3:]
    for i in range(0,len(rows),100):
        sql.append('INSERT INTO bike_dw.rt_history_profile ('+','.join(COLS)+') VALUES '+','.join('('+','.join(val((dict(r,batch_id=batch))[k]) for k in COLS)+')' for r in rows[i:i+100])+';')
    for i in range(0,len(links),100):
        sql.append('INSERT INTO bike_dw.rt_station_history_bridge (station_id,history_station_id,match_method,distance_m) VALUES '+','.join('('+','.join(val(v) for v in row)+')' for row in links[i:i+100])+';')
    # Strict mode + NOT NULL guard makes a failed check abort the mysql batch
    # before COMMIT. The connection must not use --force.
    sql.append('INSERT INTO bike_dw.history_publish_guard SELECT IF('
        f'(SELECT COUNT(*) FROM bike_dw.rt_history_profile)={len(rows)} AND '
        f'(SELECT COUNT(*) FROM bike_dw.rt_history_profile WHERE batch_id={val(batch)})={len(rows)} AND '
        f'(SELECT COUNT(*) FROM bike_dw.rt_station_history_bridge)={len(links)} AND '
        f"(SELECT COUNT(*) FROM bike_dw.rt_station_fusion WHERE history_match='MATCHED' AND history_batch={val(batch)})={len(links)} AND "
        '(SELECT COUNT(*) FROM bike_dw.rt_station_fusion)=(SELECT COUNT(*) FROM bike_dw.rt_station_latest),1,NULL);')
    sql.append('COMMIT;')
    return '\n'.join(sql)+'\n', {'batch':batch,'history_rows':len(rows),'matches':len(links),'unmatched':audit}

if __name__=='__main__':
    p=Path(sys.argv[1]); rows=json.loads((p/'history.json').read_text());current=[json.loads(l) for l in (p/'current.jsonl').read_text().splitlines() if l.strip()];manifest=json.loads((p/'offline_manifest.json').read_text())
    sql,audit=build(rows,current,manifest,monotonic="--monotonic" in sys.argv[2:])
    (p/'publish.sql').write_text(sql);(p/'match_audit.json').write_text(json.dumps(audit,ensure_ascii=False,indent=2))
    print('[CHECK] History rows:',len(rows),'matched:',audit['matches'])
