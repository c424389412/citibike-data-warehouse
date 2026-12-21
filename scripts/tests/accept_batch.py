#!/usr/bin/env python3
"""Generic batch acceptance; default is non-writing preflight. No automatic capture."""
import argparse,json,sys,subprocess,zipfile
from pathlib import Path
ROOT=Path(__file__).resolve().parents[2]
sys.path[:0]=[str(ROOT/'engineering'),str(ROOT/'src')]
import ops
from common.completion import sha256_file

def main():
    p=argparse.ArgumentParser();p.add_argument('config',type=Path)
    p.add_argument('--execute',action='store_true')
    p.add_argument('--preview-history',action='store_true',help='Read-only profile preview after deep verification')
    a=p.parse_args();c=json.loads(a.config.read_text());mode,batch,args=ops.validate_conf(c)
    print('[CHECK] batch:',batch,'mode:',mode,flush=True)
    if mode=='ingest':
        archive=Path('/data/raw/citibike')/(args[0]+'-citibike-tripdata.zip')
        with zipfile.ZipFile(archive) as z:
            bad=z.testzip()
            if bad: raise ValueError('Corrupt ZIP member: '+bad)
        print('[CHECK] ZIP SHA256:',sha256_file(archive),flush=True)
        if batch not in ops.completed_batches():ops.disk(int(ops.RUNTIME['BIKE_NEW_MONTH_MIN_GIB']))
    if not a.execute:
        print('[SUCCESS] Batch preflight only; no data written');return
    result=ops.offline(c)
    if c.get("publish_history",False):ops.finish_batch(c,result)
    else:ops.deep_verify(result)
    if a.preview_history:ops.invoke(['bash','scripts/realtime/publish_history_version.sh',result,'--check-only'],timeout=1800)
    print('[SUCCESS] Generic batch acceptance:',result)

if __name__=='__main__':main()
