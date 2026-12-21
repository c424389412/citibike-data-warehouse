#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
# Verify registration without executing scheduled tasks or exposing generated credentials.
bash scripts/af.sh dags list --output json > logs/airflow_dags.json
bash scripts/af.sh dags list-import-errors --output json > logs/airflow_import_errors.json
python3 - <<'PY'
import json
from pathlib import Path
def read_cli_json(path):
    text = path.read_text()
    decoder = json.JSONDecoder()
    for i, ch in enumerate(text):
        if ch != '[':
            continue
        try:
            value, end = decoder.raw_decode(text[i:])
        except json.JSONDecodeError:
            continue
        if isinstance(value, list) and all(isinstance(x, dict) for x in value) and not text[i+end:].strip():
            return value
    raise RuntimeError(f'No valid JSON list found in {path}')

p = Path('logs')
d = read_cli_json(p/'airflow_dags.json')
e = read_cli_json(p/'airflow_import_errors.json')
assert not e,e
expected={'bike_offline_incremental','bike_realtime_capture','bike_system_monitor','bike_engineering_smoke'}
assert expected.issubset({x['dag_id'] for x in d}),d
print('[SUCCESS] Four Airflow DAGs registered; no import errors')
PY
sudo systemctl is-active bike-airflow.service
bash scripts/af.sh dags unpause bike_engineering_smoke
run="engineering_$(date +%Y%m%d_%H%M%S)"
bash scripts/af.sh dags trigger -r "$run" bike_engineering_smoke
printf '[SUBMITTED] Engineering smoke run: %s\n' "$run"
echo '[INFO] Scheduled capture and monitor remain paused until explicitly enabled.'
