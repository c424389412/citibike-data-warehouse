"""Pure Python checks for completion replay and pre-COMMIT guard construction."""
import sys,tempfile
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'src'),str(ROOT/'realtime/ads')]
from common.completion import check_replay,sha256_file
from publish_history_version import build

def reject(fn):
    try:fn()
    except ValueError:return
    raise AssertionError('Expected rejection')

c=dict(batch='b202601',month='202601',attempt='a1',start='2025-12-15',end='2026-01-30',train_end='2026-01-15',valid_end='2026-01-22',target_hour='2026-01-30 08:00:00')
with tempfile.TemporaryDirectory() as d:
    f=Path(d)/'input';f.write_bytes(b'a');digest=sha256_file(f)
    m=dict(snapshot=c['batch'],source_month=c['month'],attempt=c['attempt'],analysis_start=c['start'],analysis_end=c['end'],train_end=c['train_end'],validation_end=c['valid_end'],target_hour_new_york=c['target_hour'],input_sha256=digest)
    assert check_replay(m,c,digest)==c['batch']
    reject(lambda:check_replay(m,dict(c,attempt='a2'),digest))
    reject(lambda:check_replay(m,dict(c,start='2025-12-16'),digest))
    f.write_bytes(b'b');reject(lambda:check_replay(m,c,sha256_file(f)))
    reject(lambda:check_replay(dict(m,input_sha256=None),c,digest))
r=dict(station_id='a',representative_name='A',median_lat=40.7,median_lng=-74,observed_days=20,total_departures=100,total_arrivals=200,total_flow=300,avg_departures_per_observed_day=5,flow_level='high_flow',balance_type='balanced',peak_flow_pattern='other',analysis_start='2025-12-15',analysis_end='2026-01-30')
m=dict(snapshot='b202601',analysis_start=r['analysis_start'],analysis_end=r['analysis_end'],snapshot_tables={'bike_dw.ads_station_profile_b202601':1})
sql,audit=build([r],[dict(id='a',name='A',lat=40.7,lon=-74)],m)
assert sql.index('CREATE TEMPORARY TABLE')<sql.index('START TRANSACTION;')<sql.index('INSERT INTO bike_dw.history_publish_guard')<sql.index('COMMIT;')
assert sql.count('COMMIT;')==1 and audit['matches']==1
print('[SUCCESS] Completion replay and history guard unit tests passed')
