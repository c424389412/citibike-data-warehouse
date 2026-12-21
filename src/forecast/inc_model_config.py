
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

from common.batch_contract import batch_id

def snapshot(table, batch):
    return table + '_' + batch_id(batch)

def model_path(batch):
    return 'hdfs://hadoop01:9000/bike-dw/models/station_forecast/' + batch_id(batch)
