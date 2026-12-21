import json,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[1]/'jobs'))
from rt_logic import decode,metadata,status
p=dict(station_id='001',num_bikes_available=3,num_docks_available=17,is_installed=1,is_renting=1,is_returning=1,last_reported=1000)
e=dict(schema_version=1,feed='station_status',station_id='001',event_id='a'*64,feed_updated_at=1000,collected_at_ms=1001000,payload_json=json.dumps(p))
assert decode(json.dumps(e))[2] is None
assert decode('bad')[2]
assert status(e,p,None,None)['risk']=='LOW'
assert status(e,dict(p,num_bikes_available=0),None,None)['risk']=='EMPTY'
assert status(e,dict(p,num_docks_available=0),None,None)['risk']=='FULL'
assert status(e,dict(p,is_renting=0),None,None)['risk']=='OFFLINE'
assert status(e,dict(p,last_reported=1),None,None)['risk']=='STALE'
assert status(e,p,None,dict(event_ms=940000,bikes=4))['delta_bikes']==-1
assert status(e,p,None,dict(event_ms=1000,bikes=4))['delta_bikes'] is None
assert metadata(dict(capacity=20,lat=40.7,lon=-74,region_id='1'))['region_id']=='1'
try: status(e,dict(p,num_bikes_available=-1),None,None)
except ValueError: pass
else: raise AssertionError('negative inventory accepted')
print('[SUCCESS] pure normalization tests')
