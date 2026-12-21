
# Allow direct execution of this layer entry point.
import sys as _sys
from pathlib import Path as _Path
_sys.path.insert(0, str(_Path(__file__).resolve().parents[1]))

import argparse
import hashlib
import json
import uuid
import re
import tempfile
import subprocess
from pathlib import Path

from common.zip_utils import extract_csv_members


def hdfs(*args):
    subprocess.run(
        ["hdfs", "dfs", *args],
        check=True
    )


def main():

    parser = argparse.ArgumentParser()

    parser.add_argument("--zip", type=Path, required=True)
    parser.add_argument("--month", required=True)

    args = parser.parse_args()

    month = args.month
    zip_path = args.zip.resolve()

    if not re.fullmatch(r"\d{4}(0[1-9]|1[0-2])", month):
        parser.error("month 必须为 YYYYMM 格式")

    if not zip_path.is_file():
        raise FileNotFoundError(zip_path)

    raw_path = f"/bike-dw/raw/citibike/{month}"

    def digest(path):
        h=hashlib.sha256()
        with path.open('rb') as f:
            for chunk in iter(lambda:f.read(1024*1024),b''): h.update(chunk)
        return h.hexdigest()

    fingerprint=digest(zip_path)
    def exists(path):
        return subprocess.run(['hdfs','dfs','-test','-e',path]).returncode==0
    if exists(raw_path):
        if not exists(raw_path+'/_input.json'):
            raise FileExistsError('Legacy or incomplete raw directory; use audited prepared input: '+raw_path)
        receipt=json.loads(subprocess.check_output(['hdfs','dfs','-cat',raw_path+'/_input.json'],text=True))
        if receipt.get('sha256')!=fingerprint or receipt.get('month')!=month:
            raise ValueError('Different input for existing month; no overwrite allowed')
        for name, size in receipt['files'].items():
            actual=subprocess.check_output(['hdfs','dfs','-stat','%b',raw_path+'/'+name],text=True).strip()
            if int(actual)!=size: raise ValueError('Raw file size mismatch: '+name)
        print('[SKIP] Matching raw upload receipt:',month); return
    candidate=raw_path+'._upload_'+uuid.uuid4().hex
    with tempfile.TemporaryDirectory(prefix=f'citibike_{month}_') as temp:
        files=extract_csv_members(zip_path,Path(temp))
        import csv
        from common.zip_utils import REQUIRED
        for f in files:
            with f.open(encoding='utf-8-sig',newline='') as inp:
                header=next(csv.reader(inp),[])
            if not REQUIRED.issubset(header) or len(set(header))!=len(header):
                raise ValueError('Invalid CSV header: '+f.name)
        receipt={'month':month,'sha256':fingerprint,'files':{f.name:f.stat().st_size for f in files}}
        if digest(zip_path)!=fingerprint: raise ValueError('Input changed during extraction')
        hdfs('-mkdir','-p',candidate)
        for f in files: hdfs('-put',str(f),candidate)
        marker=Path(temp)/'_input.json';marker.write_text(json.dumps(receipt,sort_keys=True))
        hdfs('-put',str(marker),candidate)
        if exists(raw_path): raise FileExistsError(raw_path)
        hdfs('-mv',candidate,raw_path)

    print(f"Raw data upload completed: {raw_path}")


if __name__ == "__main__":
    main()