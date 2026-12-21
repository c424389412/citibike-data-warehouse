
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import json, sys
from pathlib import Path
from pyspark.sql import SparkSession, functions as F

from common.batch_contract import batch_id
batch=batch_id(sys.argv[1])
manifest=json.loads(Path('/out/offline_manifest.json').read_text())
if manifest['snapshot']!=batch: raise ValueError('Manifest version mismatch')
spark=SparkSession.builder.appName('bike-rt-c-history-export').enableHiveSupport().getOrCreate()
spark.sparkContext.setLogLevel('WARN')
try:
    assert spark.sparkContext.master=='local[1]'
    t='bike_dw.ads_station_profile_'+batch
    cols=['station_id','representative_name','median_lat','median_lng','observed_days','total_departures','total_arrivals','total_flow','avg_departures_per_observed_day','flow_level','balance_type','peak_flow_pattern','analysis_start','analysis_end']
    rows=[r.asDict() for r in spark.table(t).select(*cols).collect()]
    assert rows and len(rows)==int(manifest['snapshot_tables'][t]) and len({r['station_id'] for r in rows})==len(rows)
    assert all(r['station_id'] and str(r['analysis_start'])==manifest['analysis_start'] and str(r['analysis_end'])==manifest['analysis_end'] for r in rows)
    assert all(r['observed_days']>0 and r['total_departures']+r['total_arrivals']==r['total_flow'] for r in rows)
    Path('/out/history.json').write_text(json.dumps(rows,default=str,allow_nan=False,ensure_ascii=False),encoding='utf-8')
    print('[SUCCESS] Historical profiles exported:',len(rows))
finally: spark.stop()
