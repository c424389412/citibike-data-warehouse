"""Check an immutable completion receipt against an exact input and request."""
import hashlib
from pathlib import Path


def sha256_file(path):
    h=hashlib.sha256()
    with Path(path).open('rb') as f:
        for chunk in iter(lambda:f.read(1024*1024),b''):
            h.update(chunk)
    return h.hexdigest()


def check_replay(manifest, conf, digest):
    mapping={'snapshot':'batch','source_month':'month','analysis_start':'start',
             'analysis_end':'end','train_end':'train_end','validation_end':'valid_end',
             'target_hour_new_york':'target_hour'}
    for field,key in mapping.items():
        if manifest.get(field)!=conf.get(key):
            raise ValueError('Completed batch differs: '+field)
    if manifest.get('attempt')!=conf.get('attempt','a1'):
        raise ValueError('Completed batch attempt differs')
    if not manifest.get('input_sha256') or manifest['input_sha256']!=digest:
        raise ValueError('Completed batch lacks matching input fingerprint; use verify_existing for historical snapshots')
    return manifest['snapshot']
