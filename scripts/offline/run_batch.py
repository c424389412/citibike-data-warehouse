#!/usr/bin/env python3
"""Run the same offline entry as Airflow without scheduling a DAG."""
import argparse,json,sys
from pathlib import Path
sys.path.insert(0,str(Path(__file__).resolve().parents[2]/'engineering'))
import ops
p=argparse.ArgumentParser();p.add_argument('config',type=Path);p.add_argument('--check-only',action='store_true');a=p.parse_args()
c=json.loads(a.config.read_text());mode,batch,args=ops.validate_conf(c)
if a.check_only: print('[SUCCESS] Batch configuration validated:',batch)
else:
    batch=ops.offline(c)
    ops.finish_batch(c,batch)
    print('[SUCCESS] Offline batch:',batch)
