#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
sudo -v
python3 - <<'PY'
import json,urllib.request
base='http://127.0.0.1:8081'
def get(p):
    with urllib.request.urlopen(base+p,timeout=10) as r: return json.load(r)
jobs=[j for j in get('/jobs/overview')['jobs'] if j['state']=='RUNNING']
assert len(jobs)==2, jobs
for j in jobs:
    c=get('/jobs/'+j['jid']+'/checkpoints'); completed=c['counts']['completed']; latest=c['latest']['completed']; print('[CHECK]',j['name'],j['jid'],'completed=',completed,'latest=',latest and latest.get('external_path'))
    assert completed>0 and latest and str(latest.get('external_path')).startswith('hdfs:'), 'No successful HDFS checkpoint'
PY
sudo mysql -e "SELECT COUNT(*) AS station_rows,COUNT(DISTINCT station_id) AS unique_stations,MIN(event_ms),MAX(event_ms),SUM(metadata_known=0) AS unknown_metadata FROM bike_dw.rt_station_latest; SELECT risk,COUNT(*) AS stations FROM bike_dw.rt_station_latest GROUP BY risk; SELECT COUNT(*) AS windows_5m,SUM(samples) AS samples FROM bike_dw.rt_region_5m; SELECT COUNT(*) AS windows_15m,SUM(samples) AS samples FROM bike_dw.rt_region_15m;"
sudo docker exec hadoop01 hdfs dfs -du -h /bike-dw/realtime
sudo docker exec hadoop01 hdfs dfs -count /bike-dw/realtime/ods /bike-dw/realtime/dwd
for t in ods dwd; do
  sudo docker exec hadoop01 hdfs dfs -ls -R "/bike-dw/realtime/$t" | awk '$1 ~ /^-/ && $NF !~ /\/\./ {n++} END {print "[CHECK] Finished archive files:",n+0; exit (n==0)}'
done
read -r latest w5 w15 < <(sudo mysql -NBe 'SELECT (SELECT COUNT(*) FROM bike_dw.rt_station_latest),(SELECT COUNT(*) FROM bike_dw.rt_region_5m),(SELECT COUNT(*) FROM bike_dw.rt_region_15m)')
(( latest>0 && w5>0 && w15>0 )) || { echo '[PENDING] Windows not yet closed or output absent; inspect timestamps and job logs'; exit 2; }
df -h /
echo '[SUCCESS] RT-B live jobs, HDFS checkpoints, archives and MySQL outputs present'
