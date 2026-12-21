"""Shared batch input contract; dates are inclusive New York business dates."""
import re
from datetime import date, timedelta, datetime
from common.time_axis import feature_splits, target_epoch


def batch_id(value):
    if not isinstance(value,str) or not re.fullmatch(r'b[0-9]{4}(0[1-9]|1[0-2])(?:_[a-z0-9]+)?',value) or len(value)>24:
        raise ValueError('Invalid batch identifier')
    return value


def validate(month,start,end,train_end,valid_end,target,batch=None):
    if not re.fullmatch(r'[0-9]{4}(0[1-9]|1[0-2])',month):
        raise ValueError('Invalid source month')
    s,e,t,v=map(date.fromisoformat,(start,end,train_end,valid_end))
    if tuple(map(str,(s,e,t,v)))!=(start,end,train_end,valid_end):
        raise ValueError('Use canonical YYYY-MM-DD dates')
    h=datetime.strptime(target,'%Y-%m-%d %H:%M:%S')
    feature_splits(s,e,t,v,1); target_epoch(target)
    if not (v<h.date()<=e and e.strftime('%Y%m')==month):
        raise ValueError('Invalid batch range or prediction date')
    if batch is not None and not (batch_id(batch)==('b'+month) or batch.startswith('b'+month+'_')):
        raise ValueError('Batch/month mismatch')
    return [month,start,end,train_end,valid_end,target]
