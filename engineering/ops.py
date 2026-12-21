"""Host-side operations: no Airflow or DB passwords in task arguments or logs."""
from pathlib import Path
from contextlib import contextmanager
from datetime import datetime, timezone, date
import fcntl, json, os, re, shutil, subprocess, sys, time, urllib.request
ROOT=Path(os.environ.get('BIKE_PROJECT_ROOT',Path(__file__).resolve().parents[1]))
RUNTIME = dict(line.strip().split('=', 1) for line in (ROOT/'config/runtime.conf').read_text().splitlines() if line.strip() and not line.lstrip().startswith('#'))
FLINK_API = f"http://{RUNTIME['BIKE_FLINK_HOST']}:{RUNTIME['BIKE_FLINK_PORT']}"
RT_MIN_GIB = int(RUNTIME['BIKE_RT_MIN_GIB'])
CAPTURE_MIN_GIB = int(RUNTIME['BIKE_CAPTURE_MIN_GIB'])
OFFLINE_MIN_GIB = int(RUNTIME['BIKE_OFFLINE_MIN_GIB'])
FEED_MAX_AGE = int(RUNTIME['BIKE_FEED_MAX_AGE_SECONDS'])
CHECKPOINT_MAX_AGE = int(RUNTIME['BIKE_CHECKPOINT_MAX_AGE_SECONDS'])
MIN_AVAILABLE_MEM_GIB = int(RUNTIME['BIKE_MIN_AVAILABLE_MEM_GIB'])
HOME=Path(os.environ.get('BIKE_AIRFLOW_HOME',Path.home()/'.bike-airflow'))
LOG=ROOT/'logs'/'airflow_ops'
JOBS={'bike-rt-b-clean-v1','bike-rt-b-aggregate-v1'}
ENV=dict(os.environ, BIKE_AIRFLOW_HOME=str(HOME), PATH=str(ROOT/'engineering/bin')+':'+os.environ['PATH'])

def invoke(args,timeout=300,capture=False):
    x=subprocess.run(args,cwd=ROOT,env=ENV,check=True,timeout=timeout,text=True,stdout=subprocess.PIPE if capture else None,stderr=subprocess.STDOUT if capture else None)
    return x.stdout if capture else None

def mysql(sql):
    return invoke(['/usr/bin/mysql',f'--defaults-extra-file={HOME}/mysql.cnf','-NB','-e',sql],capture=True).strip()

def get(path):
    with urllib.request.urlopen(FLINK_API+path,timeout=10) as f: return json.load(f)

def report(kind,data):
    LOG.mkdir(parents=True,exist_ok=True)
    record={'time_utc':datetime.now(timezone.utc).isoformat(),'kind':kind,**data}
    with (LOG/'events.jsonl').open('a') as f:
        fcntl.flock(f,fcntl.LOCK_EX); f.write(json.dumps(record,ensure_ascii=False,default=str)+'\n')
    print(json.dumps(record,ensure_ascii=False,default=str),flush=True)

@contextmanager
def lock():
    LOG.mkdir(parents=True,exist_ok=True)
    with (LOG/'operations.lock').open('a') as f:
        try: fcntl.flock(f,fcntl.LOCK_EX|fcntl.LOCK_NB)
        except BlockingIOError: raise RuntimeError('Another Airflow project operation is active')
        yield

def disk(min_gib):
    free=shutil.disk_usage('/').free/1024**3
    if free<min_gib: raise RuntimeError(f'Disk available {free:.2f} GiB; require {min_gib} GiB')
    return free

def job_status():
    jobs=[j for j in get('/jobs/overview')['jobs'] if j['state']=='RUNNING']
    if len(jobs)!=2 or {j['name'] for j in jobs}!=JOBS: raise RuntimeError('Expected exactly two running RT-B jobs')
    out=[]
    for j in jobs:
        c=get('/jobs/'+j['jid']+'/checkpoints'); last=c['latest']['completed']
        if not last or not str(last.get('external_path','')).startswith('hdfs:'): raise RuntimeError('Missing HDFS checkpoint: '+j['name'])
        age=time.time()-last['latest_ack_timestamp']/1000 if 'latest_ack_timestamp' in last else time.time()-last['trigger_timestamp']/1000
        if age>CHECKPOINT_MAX_AGE: raise RuntimeError(f'Checkpoint stale for {j["name"]}: {age:.0f}s')
        out.append({'name':j['name'],'id':j['jid'],'checkpoint':last['id'],'checkpoint_age_s':round(age,1),'completed':c['counts']['completed'],'failed':c['counts']['failed']})
    return out

def monitor(require_fresh=False):
    mem={x.split(':',1)[0]:int(x.split()[1]) for x in Path('/proc/meminfo').read_text().splitlines() if x.startswith(('MemTotal:','MemAvailable:'))}
    available=mem['MemAvailable']/1024**2
    free=disk(RT_MIN_GIB)
    jobs=job_status()
    n,k,latest,unknown,w5,w15=map(int,mysql('SELECT COUNT(*),COUNT(DISTINCT station_id),COALESCE(MAX(event_ms),0),COALESCE(SUM(metadata_known=0),0),(SELECT COUNT(*) FROM bike_dw.rt_region_5m),(SELECT COUNT(*) FROM bike_dw.rt_region_15m) FROM bike_dw.rt_station_latest').split('\t'))
    if n<=0 or n!=k or min(w5,w15)<=0: raise RuntimeError('Realtime data quality check failed')
    age=time.time()-latest/1000
    warnings=[]
    if free<OFFLINE_MIN_GIB: warnings.append('disk_below_offline_threshold')
    if available<MIN_AVAILABLE_MEM_GIB: warnings.append('memory_low')
    if age>FEED_MAX_AGE: warnings.append('feed_stale_or_capture_paused')
    if unknown: warnings.append('unknown_station_metadata')
    if require_fresh and age>FEED_MAX_AGE: raise RuntimeError('Latest snapshot older than five minutes')
    counts={}
    for line in mysql('SELECT history_match,COUNT(*) FROM bike_dw.rt_station_fusion GROUP BY history_match').splitlines():
        key,value=line.split('\t'); counts[key]=int(value)
    if sum(counts.values())!=n: raise RuntimeError('Fusion row count mismatch')
    data=dict(disk_free_gib=round(free,2),mem_available_gib=round(available,2),load_average=os.getloadavg(),cpu_count=os.cpu_count(),station_rows=n,unknown_metadata=unknown,latest_event_ms=latest,feed_age_s=round(age,1),windows_5m=w5,windows_15m=w15,history_match=counts,jobs=jobs,warnings=warnings)
    report('monitor',data)
    return data

def producer_guard():
    names=invoke(['sudo','docker','ps','--format','{{.Names}}'],capture=True)
    if any(x.startswith('bike-rt-producer-run-') for x in names.splitlines()): raise RuntimeError('Producer already running; refuse overlap')

def capture():
    with lock():
        disk(CAPTURE_MIN_GIB); job_status(); producer_guard()
        # One bounded invocation; no endless producer, no automatic offset reset.
        result=invoke(['bash','scripts/capture_rt_b.sh','1'],timeout=300,capture=True)
        print(result,flush=True)
        times=re.findall(r'station_status records=\d+ feed_updated_at=(\d+)',result)
        if len(times)!=1: raise RuntimeError('Missing successful capture receipt')
        target=int(times[0])*1000
        for _ in range(30):
            latest=int(mysql('SELECT COALESCE(MAX(event_ms),0) FROM bike_dw.rt_station_latest'))
            if latest>=target:
                report('capture',{'target_event_ms':target,'latest_event_ms':latest}); return target
            time.sleep(5)
        raise RuntimeError('MySQL has not reached captured event time')

def manifest(batch):
    if not re.fullmatch(r'b\d{6}(?:_[a-z0-9]+)?',batch): raise ValueError('Invalid batch identifier')
    raw=invoke(['sudo','docker','exec','hadoop01','hdfs','dfs','-cat','/bike-dw/warehouse/_incremental/completed_batches/'+batch+'.json'],capture=True)
    m=json.loads(raw)
    if m.get('snapshot')!=batch or len(m.get('snapshot_tables',{}))<11 or any(int(v)<=0 for v in m['snapshot_tables'].values()): raise RuntimeError('Invalid offline completion manifest')
    report('offline_manifest',{'batch':batch,'source_month_counts':m['source_month_counts'],'snapshot_tables':m['snapshot_tables'],'selected_model':m.get('selected_model')})
    return batch

def validate_conf(c):
    sys.path.insert(0,str(ROOT/'src'))
    from common.batch_contract import batch_id,validate
    mode=c.get('mode','verify_existing')
    publish=c.get('publish_history',False)
    if type(publish) is not bool or (publish and mode!='ingest'):
        raise ValueError('publish_history must be boolean and requires ingest mode')
    batch=batch_id(c.get('batch',RUNTIME['BIKE_SMOKE_BASELINE']) if mode=='verify_existing' else c['batch'])
    if mode=='verify_existing': return mode,batch,[]
    if mode!='ingest': raise ValueError('mode must be verify_existing or ingest')
    keys=('month','start','end','train_end','valid_end','target_hour')
    values=[c[k] for k in keys]
    if not all(isinstance(x,str) for x in values): raise ValueError('Expected string dates')
    validate(*values,batch)
    if not re.fullmatch(r'a[1-9][0-9]*',c.get('attempt','a1')): raise ValueError('Invalid attempt')
    if not (Path('/data/raw/citibike')/(values[0]+'-citibike-tripdata.zip')).is_file(): raise FileNotFoundError('Monthly input archive absent')
    return mode,batch,values

@contextmanager
def spark_services():
    names=invoke(['sudo','docker','ps','--format','{{.Names}}'],capture=True).splitlines()
    if any(n in names for n in ('spark-client','bike-rt-c-history-export','bike-final-retrain','bike-perf-spark')):
        raise RuntimeError('Another Spark client is active')
    services=['spark-master','spark-worker01','spark-worker02']; started=[]
    try:
        for name in services:
            if name not in names:
                invoke(['sudo','docker','start',name]); started.append(name)
        for _ in range(40):
            try:
                with urllib.request.urlopen('http://127.0.0.1:8080/json/',timeout=5) as r: d=json.load(r)
                if len([w for w in d.get('workers',[]) if w.get('state')=='ALIVE'])>=2: break
            except (OSError,ValueError): pass
            time.sleep(3)
        else: raise RuntimeError('Spark workers not registered')
        yield
    finally:
        if started: invoke(['sudo','docker','stop',*reversed(started)],timeout=120)


def completed_batches():
    # A failed HDFS command is an error, not evidence that a batch is absent.
    listing=invoke(['sudo','docker','exec','hadoop01','hdfs','dfs','-ls','/bike-dw/warehouse/_incremental/completed_batches'],capture=True)
    return {Path(line.split()[-1]).stem for line in listing.splitlines() if line.startswith('-') and line.split()[-1].endswith('.json')}


def deep_verify(batch):
    sys.path.insert(0,str(ROOT/'src'))
    from common.batch_contract import batch_id
    batch_id(batch)
    with lock():
        disk(RT_MIN_GIB); producer_guard()
        manifest(batch)
        with spark_services():
            invoke(['bash','scripts/run_spark.sh','verify_snapshot.py','--batch',batch],timeout=1800)
    return batch


def offline(c):
    mode,batch,args=validate_conf(c)
    with lock():
        if mode=='verify_existing': return manifest(batch)
        producer_guard()
        if batch in completed_batches():
            from common.completion import check_replay,sha256_file
            raw=invoke(['sudo','docker','exec','hadoop01','hdfs','dfs','-cat','/bike-dw/warehouse/_incremental/completed_batches/'+batch+'.json'],capture=True)
            archive=Path('/data/raw/citibike')/(c['month']+'-citibike-tripdata.zip')
            check_replay(json.loads(raw),c,sha256_file(archive))
            disk(RT_MIN_GIB)
            with spark_services():
                invoke(['bash','scripts/run_spark.sh','verify_snapshot.py','--batch',batch],timeout=1800)
            report('offline_replay_verified',{'batch':batch})
            return batch
        disk(int(RUNTIME['BIKE_NEW_MONTH_MIN_GIB']))
        with spark_services():
            invoke(['env','INC_SNAPSHOT='+batch,'INC_ATTEMPT='+c.get('attempt','a1'),'bash','scripts/run_incremental.sh',*args,'--ingest'],timeout=6*3600)
            return manifest(batch)


def finish_batch(c,batch):
    """Explicit opt-in, separate recoverable step after offline completion."""
    if c.get('publish_history',False):
        deep_verify(batch)
        invoke(['bash','scripts/realtime/publish_history_version.sh',batch,'--apply-latest'],timeout=1800)
        report('history_published',{'batch':batch})
    return batch
