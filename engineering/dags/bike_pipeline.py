from datetime import datetime, timedelta, timezone
from pathlib import Path
import sys
from airflow.sdk import dag, task, get_current_context
sys.path.insert(0,str(Path(__file__).resolve().parents[1]))
import ops

START=datetime(2025,1,1,tzinfo=timezone.utc)
def alert(context):
    ti=context.get('task_instance')
    ops.report('task_failure',{'dag_id':getattr(ti,'dag_id',None),'task_id':getattr(ti,'task_id',None),'run_id':getattr(ti,'run_id',None),'exception_type':type(context.get('exception')).__name__})
COMMON=dict(start_date=START,catchup=False,max_active_runs=1,default_args={'owner':'bike-dw','on_failure_callback':alert})

@dag(dag_id='bike_offline_incremental',schedule=None,**COMMON)
def offline_dag():
    @task
    def preflight():
        c=get_current_context()['dag_run'].conf or {}; ops.validate_conf(c); return c
    @task(retries=0,execution_timeout=timedelta(hours=7))
    def execute(c): return ops.offline(c)
    @task(retries=1,retry_delay=timedelta(minutes=1))
    def verify(batch,c):
        ops.manifest(batch)
        ops.finish_batch(c,batch)
    c=preflight(); verify(execute(c),c)

@dag(dag_id='bike_realtime_capture',schedule='*/5 * * * *',**COMMON)
def capture_dag():
    @task
    def preflight(): ops.disk(ops.CAPTURE_MIN_GIB); ops.job_status(); ops.producer_guard()
    @task(retries=0,execution_timeout=timedelta(minutes=9))
    def collect(): return ops.capture()
    @task(retries=1,retry_delay=timedelta(seconds=30))
    def verify(target):
        result=ops.monitor(require_fresh=True)
        if result['latest_event_ms']<target: raise RuntimeError('Snapshot has not reached target')
    a=preflight(); b=collect(); a>>b; verify(b)

@dag(dag_id='bike_system_monitor',schedule='*/15 * * * *',**COMMON)
def monitor_dag():
    @task(retries=1,retry_delay=timedelta(minutes=1))
    def monitor(): ops.monitor()
    monitor()

@dag(dag_id='bike_engineering_smoke',schedule=None,**COMMON)
def smoke_dag():
    @task
    def before():
        c=get_current_context()['dag_run'].conf or {}
        ops.monitor(); ops.manifest(c.get('batch',ops.RUNTIME['BIKE_SMOKE_BASELINE']))
    @task(retries=0,execution_timeout=timedelta(minutes=9))
    def collect(): return ops.capture()
    @task
    def verify(target):
        r=ops.monitor(require_fresh=True)
        if r['latest_event_ms']<target: raise RuntimeError('Fresh snapshot missing')
        ops.report('engineering_smoke_passed',{'target_event_ms':target})
    a=before(); b=collect(); a>>b; verify(b)

for factory in (offline_dag,capture_dag,monitor_dag,smoke_dag): factory()
