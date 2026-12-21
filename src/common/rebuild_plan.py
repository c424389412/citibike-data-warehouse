"""Explicit input inventory for an isolated historical recomputation."""
import re
from pathlib import Path
from datetime import date
import zipfile
from common.batch_contract import validate
from common.completion import sha256_file


def identifiers(name):
    if not isinstance(name,str) or not re.fullmatch(r'r[a-z0-9]{1,24}',name):
        raise ValueError('rebuild_id must be r followed by 1..24 lowercase letters/digits')
    return 'bike_dw_rebuild_'+name, '/bike-dw/rebuilds/'+name


def next_month(month):
    d=date(int(month[:4]),int(month[4:]),1)
    return ('%04d%02d'%(d.year+(d.month==12),1 if d.month==12 else d.month+1))


def plan(conf):
    db,root=identifiers(conf['rebuild_id'])
    archives=conf['archives']
    if not isinstance(archives,dict) or not archives: raise ValueError('Explicit full archive inventory required')
    months=sorted(archives)
    if not all(re.fullmatch(r'[0-9]{4}(0[1-9]|1[0-2])',m) for m in months):raise ValueError('Invalid inventory month')
    if any(next_month(a)!=b for a,b in zip(months,months[1:])):raise ValueError('Inventory must be contiguous; supply missing months explicitly')
    args=validate(months[-1],*[conf[k] for k in ('start','end','train_end','valid_end','target_hour')],conf['batch'])
    if conf['start'][:7].replace('-','')<months[0]:raise ValueError('Analysis starts before inventory')
    inputs={}
    for m in months:
        f=Path(archives[m])
        if not f.is_absolute() or not f.is_file() or ',' in str(f.resolve()):raise ValueError('Missing absolute archive path for '+m)
        with zipfile.ZipFile(f) as z:
            csvs=[i for i in z.infolist() if not i.is_dir() and i.filename.lower().endswith('.csv')]
            if not csvs:raise ValueError('No CSV members for '+m)
            size=sum(i.file_size for i in csvs)
        inputs[m]={'path':str(f.resolve()),'sha256':sha256_file(f),'csv_bytes':size}
    if len({v['path'] for v in inputs.values()})!=len(inputs):raise ValueError('Archive reused for distinct months')
    return dict(rebuild_id=conf['rebuild_id'],database=db,root=root,months=months,inputs=inputs,
                batch=conf['batch'],dates=args[1:],mode='isolated_candidate_only')


def rewrite(text, name):
    """Materialize an auditable isolated copy; original jobs stay unchanged."""
    db,root=identifiers(name)
    return re.sub(r'\bbike_dw\b',db,text).replace('/bike-dw/',root+'/')


def require_inventory(plan, existing):
    if not set(existing).issubset(plan['months']):
        raise ValueError('Candidate would omit existing source months: '+str(sorted(set(existing)-set(plan['months']))))
