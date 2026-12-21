"""Local regression: contracts, fusion SQL generation, raw upload retry with fake HDFS."""
import json, sys, tempfile, zipfile, subprocess, shutil
from pathlib import Path
from unittest.mock import patch
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(ROOT/'realtime/ads'),str(ROOT/'engineering')]
from common.batch_contract import validate,batch_id
from common.time_axis import elapsed_hours
from common.zip_utils import REQUIRED
from ods import upload_raw
from publish_history_version import build
import ops

def fails(fn):
    try:fn()
    except (ValueError,FileExistsError,RuntimeError):return
    raise AssertionError('Expected failure')

for month,start,end,train,valid,target in [
    ('202503','2025-01-02','2025-03-30','2025-03-15','2025-03-22','2025-03-30 08:00:00'),
    ('202601','2025-12-15','2026-01-30','2026-01-15','2026-01-22','2026-01-30 08:00:00'),
    ('202511','2025-10-15','2025-11-29','2025-11-15','2025-11-22','2025-11-29 08:00:00')]:
    assert validate(month,start,end,train,valid,target,'b'+month)[0]==month
fails(lambda:batch_id('b202513'))
fails(lambda:validate('202503','2025-01-02','2025-03-30','2025-03-15','2025-03-22','2025-03-30 08:00:00','b202504'))
fails(lambda:validate('202511','2025-10-15','2025-11-29','2025-10-25','2025-10-30','2025-11-02 01:00:00','b202511'))
assert ops.validate_conf({'mode':'verify_existing','batch':'b202502'})==('verify_existing','b202502',[])
row=dict(station_id='a',representative_name="A's bike",median_lat=40.7,median_lng=-74,observed_days=20,total_departures=100,total_arrivals=200,total_flow=300,avg_departures_per_observed_day=5,flow_level='high_flow',balance_type='balanced',peak_flow_pattern='other',analysis_start='2025-01-01',analysis_end='2025-04-29')
m=dict(snapshot='b202504',analysis_start=row['analysis_start'],analysis_end=row['analysis_end'],snapshot_tables={'bike_dw.ads_station_profile_b202504':1})
sql,audit=build([row],[dict(id='a',name=row['representative_name'],lat=40.7,lon=-74)],m)
assert sql.count('START TRANSACTION;')==1 and sql.count('COMMIT;')==1 and audit['matches']==1
assert "A's bike" not in sql and '62323032353034' in sql
fails(lambda:build([dict(row,total_flow=999)],[dict(id='a',name='A',lat=40.7,lon=-74)],m))
fails(lambda:build([row],[dict(id='b',name='other',lat=40.7,lon=-74)],m))
# Simulate HDFS shell commands against a temporary filesystem; not a Hadoop integration test.
with tempfile.TemporaryDirectory() as tmp:
    temp=Path(tmp); archive=temp/'input.zip';fs=temp/'hdfs';fs.mkdir()
    def makezip(data):
        with zipfile.ZipFile(archive,'w') as z:z.writestr('rides.csv',','.join(sorted(REQUIRED))+'\n'+data+'\n')
    makezip('x')
    def fake(cmd,check=False,**kw):
        op,*args=cmd[2:];path=lambda x:fs/x.lstrip('/')
        if op=='-test':return subprocess.CompletedProcess(cmd,0 if path(args[-1]).exists() else 1)
        if op=='-mkdir':path(args[-1]).mkdir(parents=True,exist_ok=True)
        elif op=='-put':shutil.copy2(args[0],path(args[1])/Path(args[0]).name)
        elif op=='-mv':path(args[0]).rename(path(args[1]))
        else:raise AssertionError(cmd)
        return subprocess.CompletedProcess(cmd,0)
    def output(cmd,**kw):
        op,*args=cmd[2:]; p=fs/args[-1].lstrip('/')
        return p.read_text() if op=='-cat' else str(p.stat().st_size)
    with patch.object(upload_raw.subprocess,'run',fake),patch.object(upload_raw.subprocess,'check_output',output),patch.object(sys,'argv',['upload_raw.py','--zip',str(archive),'--month','202504']):
        upload_raw.main();upload_raw.main();makezip('changed');fails(upload_raw.main)
        assert (fs/'bike-dw/raw/citibike/202504/_input.json').exists()
print('[SUCCESS] Stage 4 consolidated local contracts passed')
