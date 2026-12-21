#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$(realpath "$0")")/../.."
trap 'echo "[ERROR] RT-B preparation failed at line $LINENO" >&2' ERR
sudo -v
curl -fsS http://127.0.0.1:8081/jobs/overview | python3 -c 'import json,sys; assert all(j["state"] in ("FINISHED","FAILED","CANCELED") for j in json.load(sys.stdin)["jobs"]), "Active Flink job exists"'
(( $(df -Pk / | awk 'NR==2 {print $4}') >= 5*1024*1024 )) || { echo '[STOP] Need 5 GiB free'; exit 1; }
base=deploy/realtime
mkdir -p "$base/rt-b-libs"
# Existing verified Spark distribution contains a matched shaded Hadoop client pair.
if ! compgen -G "$base/rt-b-libs/hadoop-client-api-*.jar" >/dev/null || ! compgen -G "$base/rt-b-libs/hadoop-client-runtime-*.jar" >/dev/null; then
  echo '[STEP] Reuse Hadoop client jars from existing Spark image'
  sudo docker run --rm --entrypoint bash bike-spark:3.5.8 -ec 'cd /opt/spark/jars; tar -cf - hadoop-client-api-*.jar hadoop-client-runtime-*.jar' | tar -xf - -C "$base/rt-b-libs"
fi
mysqljar=$(find deploy/hive -type f -name 'mysql-connector-j-8.4.0.jar' -print -quit)
[[ -n "$mysqljar" ]] || { echo '[ERROR] Existing MySQL Connector/J not found'; exit 1; }
cp "$mysqljar" "$base/rt-b-libs/mysql-connector-j-8.4.0.jar"
jar=flink-connector-jdbc-3.3.0-1.20.jar
path=org/apache/flink/flink-connector-jdbc/3.3.0-1.20/$jar
if [[ ! -s "$base/rt-b-libs/$jar" ]]; then
  echo '[STEP] Download JDBC connector'
  curl -fLsS --retry 2 --connect-timeout 15 --max-time 180 "https://maven.aliyun.com/repository/central/$path" -o "$base/rt-b-libs/$jar.tmp"
  curl -fLsS --retry 2 --connect-timeout 15 --max-time 90 "https://repo.maven.apache.org/maven2/$path.sha1" -o "$base/rt-b-libs/$jar.sha1"
  digest=$(grep -Eo '[[:xdigit:]]{40}' "$base/rt-b-libs/$jar.sha1" | head -n1)
  printf '%s  %s\n' "$digest" "$base/rt-b-libs/$jar.tmp" | sha1sum -c -
  mv "$base/rt-b-libs/$jar.tmp" "$base/rt-b-libs/$jar"
fi
# Refuse malformed or mismatched jars before any cluster changes.
python3 - <<'PY'
from pathlib import Path
import zipfile,json
p=Path('deploy/realtime'); libs=p/'rt-b-libs'
a=list(libs.glob('hadoop-client-api-*.jar')); r=list(libs.glob('hadoop-client-runtime-*.jar'))
assert len(a)==len(r)==1 and a[0].name.removeprefix('hadoop-client-api-')==r[0].name.removeprefix('hadoop-client-runtime-'), 'Hadoop client version mismatch'
jars=[*a,*r,libs/'mysql-connector-j-8.4.0.jar',libs/'flink-connector-jdbc-3.3.0-1.20.jar']

extra = list(libs.glob('commons-logging-*.jar')) + list(libs.glob('snappy-java-*.jar'))
assert len(extra) == 2, 'Missing Hadoop runtime dependencies'
jars.extend(extra)
for j in jars:
    with zipfile.ZipFile(j) as z: assert z.testzip() is None,j
assert 'java.util=ALL-UNNAMED' in (p/'config.yaml').read_text(), 'Java 17 options missing'
assert './config.yaml:/opt/flink/conf/config.yaml:ro' in (p/'compose.yaml').read_text(), 'RT-A config mount missing'
for f in ('core-site.xml','hdfs-site.xml'): assert (Path('deploy/hadoop/conf')/f).exists(),f
vol=[f'./rt-b-libs/{j.name}:/opt/flink/lib/{j.name}:ro' for j in jars]+['../hadoop/conf:/opt/rt-hadoop-conf:ro','../../realtime/secrets:/app/rt-secrets:ro']
# Compose paths relative to base file. No change to existing RT-A compose.
(p/'compose.rt-b.yaml').write_text(json.dumps({'services':{s:{'volumes':vol,'environment':{'HADOOP_CONF_DIR':'/opt/rt-hadoop-conf'}} for s in ('jobmanager','taskmanager')}},indent=2)+'\n')
print('[CHECK] jars and Compose override ready:',*[j.name for j in jars])
PY
# dedicated account, no credentials on argv or console
umask 077
mkdir -p realtime/secrets
chmod 700 realtime/secrets
secret=realtime/secrets/mysql.json
if [[ ! -f "$secret" ]]; then
  existing=$(sudo mysql -NBe "SELECT COUNT(*) FROM mysql.user WHERE User='rt_writer' AND Host='172.19.0.0/255.255.0.0'")
  [[ "$existing" = 0 ]] || { echo '[ERROR] rt_writer exists but local secret is missing; inspect manually'; exit 1; }
  python3 - <<'PY'
import json,secrets
from pathlib import Path
p=Path('realtime/secrets/mysql.json'); p.write_text(json.dumps(dict(username='rt_writer',password=secrets.token_hex(24)))+'\n'); p.chmod(0o600)
PY
fi
sudo mysql < realtime/ads/sql/rt_tables.sql
python3 - <<'PY' | sudo mysql
import json,re
s=json.load(open('realtime/secrets/mysql.json')); p=s['password']; assert s['username']=='rt_writer' and re.fullmatch('[0-9a-f]{48}',p)
u="'rt_writer'@'172.19.0.0/255.255.0.0'"
print(f"CREATE USER IF NOT EXISTS {u} IDENTIFIED BY '{p}' REQUIRE SSL;")
print(f"ALTER USER {u} IDENTIFIED BY '{p}' REQUIRE SSL;")
for table in ('rt_station_latest','rt_region_5m','rt_region_15m'):
    print(f'GRANT SELECT, INSERT, UPDATE, DELETE ON bike_dw.{table} TO {u};')
PY
# Narrow HDFS permissions to realtime root only.
sudo docker exec hadoop01 hdfs dfs -mkdir -p /bike-dw/realtime
sudo docker exec hadoop01 hdfs dfs -chown flink /bike-dw/realtime
c=(sudo docker compose -f "$base/compose.yaml" -f "$base/compose.rt-b.yaml")
"${c[@]}" config -q
# Only restart idle cluster. Never cancel an existing job.
curl -fsS http://127.0.0.1:8081/jobs/overview | python3 -c 'import json,sys; assert all(j["state"] in ("FINISHED","FAILED","CANCELED") for j in json.load(sys.stdin)["jobs"]), "Active Flink job exists"'
"${c[@]}" up -d --no-build --no-deps --force-recreate jobmanager taskmanager
for i in $(seq 1 40); do
  if curl -fsS --max-time 3 http://127.0.0.1:8081/overview 2>/dev/null | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["slots-available"]>=2' 2>/dev/null; then break; fi
  sleep 3
done
curl -fsS http://127.0.0.1:8081/overview | python3 -c 'import json,sys; d=json.load(sys.stdin); assert d["slots-available"]>=2; print(d)'
for topic in bike.rt.dwd.station_status.v1 bike.rt.dim.station.v1 bike.rt.dq.reject.v1; do
  "${c[@]}" exec -T kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka:9092 --create --if-not-exists --topic "$topic" --partitions 2 --replication-factor 1 --config retention.ms=86400000 --config retention.bytes=67108864 --config segment.bytes=8388608
 done
"${c[@]}" exec -T jobmanager /opt/pyflink/bin/python -c 'from pyflink.common import Encoder, Time, Types, Duration, WatermarkStrategy; from pyflink.datastream import CheckpointingMode; from pyflink.datastream.connectors import DeliveryGuarantee; from pyflink.datastream.connectors.file_system import RollingPolicy; print("[CHECK] RT-B API imports OK")'
echo '[SUCCESS] RT-B dependencies and tables ready'
