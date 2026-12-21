#!/usr/bin/env python3
"""Full isolated recomputation using existing layer jobs; no production cutover."""
import argparse,fcntl,hashlib,json,os,sys
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(ROOT/'engineering')]
from common.rebuild_plan import plan,rewrite,require_inventory
from common.completion import sha256_file
import ops

LAYERS=('ods','dwd','dws','ads','common','forecast','incremental')

def materialize(p,where):
    hashes={}
    for folder in [*(ROOT/'src'/x for x in LAYERS),ROOT/'sql']:
        for f in sorted(folder.rglob('*')):
            if f.suffix not in ('.py','.sql') or not f.is_file() or f.is_symlink():continue
            rel=f.relative_to(ROOT); text=f.read_text(); dest=where/rel; dest.parent.mkdir(parents=True,exist_ok=True)
            dest.write_text(rewrite(text,p['rebuild_id']));hashes[str(rel)]=hashlib.sha256(text.encode()).hexdigest()
    (where/'.candidate').write_text(p['rebuild_id'])
    return hashes


def steps(p):
    for i,m in enumerate(p['months']):
        yield ('upload',m)
        yield ('ingest_ods.py','--month',m)
        yield ('dwd_trip_detail.py','--month',m)
        yield ('publish_dwd.py','trip','--month',m) if i==0 else ('inc_publish.py','trip','--month',m)
        for job in ('build_dim_station.py','dq_station_repair.py','dq_trip_audit.py','dq_station_quality_1h.py','dwd_station_event.py'):
            yield (job,'--month',m)
        yield ('publish_dwd.py','event','--month',m) if i==0 else ('inc_publish.py','event','--month',m)
    yield ('dws_station_flow_1h.py',)
    yield ('ads_station_demand_daily.py',)
    start,end,train,valid,target=p['dates'];b=p['batch']
    for layer in ('platform','od','profile','pressure','quality'):
        yield ('inc_ads.py',layer,'--batch',b,'--start',start,'--end',end)
    yield ('inc_forecast_features.py','--batch',b,'--start',start,'--end',end,'--train-end',train,'--valid-end',valid)
    yield ('inc_forecast_train.py','--batch',b)
    yield ('inc_forecast_predict.py','--batch',b,'--target-hour',target,'--model','best')


def execute(p):
    if os.environ.get('BIKE_REBUILD_ID'):raise ValueError('Nested candidate execution forbidden')
    if os.geteuid()==0:raise ValueError('Run as project owner')
    with ops.lock():
        lockpath=ROOT/'.inc_state';lockpath.mkdir(exist_ok=True)
        with (lockpath/'pipeline.lock').open('a') as lock:
            fcntl.flock(lock,fcntl.LOCK_EX|fcntl.LOCK_NB)
            ops.producer_guard(); ops.disk(int(ops.RUNTIME['BIKE_NEW_MONTH_MIN_GIB']))
            state=ROOT/'.rebuild_state'/p['rebuild_id']
            state.mkdir(parents=True,exist_ok=False)
            code=state/'code';code.mkdir()
            p['source_sha256']=materialize(p,code)
            p['source_code_sha256']=hashlib.sha256(json.dumps(p['source_sha256'],sort_keys=True).encode()).hexdigest()
            def record(): (state/'plan.json').write_text(json.dumps(p,indent=2))
            record()
            def job(*args):
                ops.disk(ops.OFFLINE_MIN_GIB)
                ops.invoke(['env','BIKE_REBUILD_ID='+p['rebuild_id'],'bash','scripts/run_spark.sh',*args],timeout=7200)
            with ops.spark_services():
                inv=ops.invoke(['bash','scripts/run_spark.sh','rebuild_admin.py','inventory'],timeout=300,capture=True)
                lines=[x for x in inv.splitlines() if x.startswith('[INVENTORY] ')]
                if len(lines)!=1:raise RuntimeError('Cannot read production inventory')
                p['production_months']=json.loads(lines[0][len('[INVENTORY] '):]);require_inventory(p,p['production_months']);record()
                job('rebuild_admin.py','bootstrap','--plan',json.dumps({k:v for k,v in p.items() if k!='source_sha256'},separators=(',',':')))
                for args in steps(p):
                    print('[REBUILD]',*args,flush=True)
                    if args[0]=='upload':
                        m=args[1]; inp=p['inputs'][m]; ops.disk(ops.OFFLINE_MIN_GIB)
                        if sha256_file(inp['path'])!=inp['sha256']:raise ValueError('Archive changed: '+m)
                        ops.invoke(['sudo','docker','run','--rm','--name','bike-raw-uploader','--network','bike-dw_bike-dw-net','--memory','1g','--cpus','1','--mount',f'type=bind,source={code}/src,target=/src,readonly','--mount',f'type=bind,source={inp["path"]},target=/input.zip,readonly','bike-hadoop:3.3.6','python3','/src/ods/upload_raw.py','--zip','/input.zip','--month',m],timeout=7200)
                    else:job(*args)
                job('rebuild_admin.py','finalize','--plan',json.dumps({k:v for k,v in p.items() if k!='source_sha256'},separators=(',',':')))
            (state/'VERIFIED').write_text('candidate only; not published\n')
            print('[SUCCESS] Isolated rebuild verified; production unchanged:',state,flush=True)


def main():
    a=argparse.ArgumentParser();a.add_argument('config',type=Path);a.add_argument('--execute',action='store_true');v=a.parse_args()
    p=plan(json.loads(v.config.read_text()));print(json.dumps(p,indent=2),flush=True)
    if v.execute:execute(p)
    else: print('[SUCCESS] Candidate plan only; no cluster writes')
if __name__=='__main__':main()
