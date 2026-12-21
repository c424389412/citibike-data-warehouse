"""Pure Python tests of candidate planning, isolation, ordering and safe rejection."""
import ast,json,sys,tempfile,zipfile
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(ROOT/'scripts/offline'),str(ROOT/'realtime/ads')]
from common.rebuild_plan import plan,identifiers,require_inventory,rewrite
from rebuild_candidate import materialize,steps
from publish_history_version import build
from common.zip_utils import REQUIRED

def reject(fn):
    try:fn()
    except ValueError:return
    raise AssertionError('Expected rejection')

with tempfile.TemporaryDirectory() as tmp:
    p=Path(tmp); archives={}
    for month in ('202512','202601'):
        f=p/(month+'.zip')
        with zipfile.ZipFile(f,'w') as z:z.writestr('rides.csv',','.join(sorted(REQUIRED))+'\n')
        archives[month]=str(f)
    conf=dict(rebuild_id='rtest1',archives=archives,batch='b202601_r1',start='2025-12-15',end='2026-01-30',train_end='2026-01-15',valid_end='2026-01-22',target_hour='2026-01-30 08:00:00')
    m=plan(conf);assert m['months']==['202512','202601'];assert m['database']=='bike_dw_rebuild_rtest1'
    require_inventory(m,['202512']);reject(lambda:require_inventory(m,['202511']))
    reject(lambda:identifiers('../prod'));reject(lambda:plan(dict(conf,archives={'202511':archives['202512'],'202601':archives['202601']})))
    reject(lambda:plan(dict(conf,archives={'202512':archives['202512'],'202601':archives['202512']})))
    code=p/'code';materialize(m,code)
    assert 'CREATE DATABASE IF NOT EXISTS bike_dw_rebuild_rtest1;' in (code/'sql/ods/ods_trip_raw.sql').read_text()
    assert '"bike_dw_rebuild_rtest1.ods_trip_raw"' in (code/'src/ods/ingest_ods.py').read_text()
    assert '/bike-dw/rebuilds/rtest1/raw/citibike/' in (code/'src/ods/upload_raw.py').read_text()
    assert 'DB.startswith(\'bike_dw_rebuild_\')' in (code/'src/incremental/rebuild_admin.py').read_text()
    jobs=list(steps(m));assert jobs.count(('publish_dwd.py','trip','--month','202512'))==1
    assert ('inc_publish.py','event','--month','202601') in jobs
    assert jobs.index(('dws_station_flow_1h.py',))>jobs.index(('inc_publish.py','event','--month','202601'))
    for j in jobs:
        if j[0]=='upload':continue
        files=list((code/'src').glob('*/'+j[0]));assert len(files)==1,j
    for f in (code/'src').rglob('*.py'):ast.parse(f.read_text(),filename=str(f))
    assert (code/'.candidate').read_text()=='rtest1'
    assert rewrite('bike_dw.foo /bike-dw/raw', 'rtest1')=='bike_dw_rebuild_rtest1.foo /bike-dw/rebuilds/rtest1/raw'
row=dict(station_id='a',representative_name='A',median_lat=40.7,median_lng=-74,observed_days=20,total_departures=100,total_arrivals=200,total_flow=300,avg_departures_per_observed_day=5,flow_level='high_flow',balance_type='balanced',peak_flow_pattern='other',analysis_start='2025-12-15',analysis_end='2026-01-30')
manifest=dict(snapshot='b202601',analysis_start=row['analysis_start'],analysis_end=row['analysis_end'],snapshot_tables={'bike_dw.ads_station_profile_b202601':1})
sql,audit=build([row],[dict(id='a',name='A',lat=40.7,lon=-74)],manifest,monotonic=True)
assert sql.index('START TRANSACTION;')<sql.index('MAX(analysis_end)')<sql.index('DELETE FROM')<sql.index('COMMIT;')
assert audit['matches']==1
print('[SUCCESS] Candidate isolation, inventory, execution order and history publication guard unit tests passed')
