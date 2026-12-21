#!/usr/bin/env bash

set -u
set -o pipefail

# 1. 定位项目根目录
PROJECT_ROOT="$(cd "$(dirname "$(realpath "${BASH_SOURCE[0]}")")/../.." && pwd)"

SOURCE_ROOT="$PROJECT_ROOT"
if [[ -n ${BIKE_REBUILD_ID:-} ]]; then
    [[ $BIKE_REBUILD_ID =~ ^r[a-z0-9]{1,24}$ ]] || exit 2
    SOURCE_ROOT="$PROJECT_ROOT/.rebuild_state/$BIKE_REBUILD_ID/code"
    [[ -d "$SOURCE_ROOT" && $(realpath "$SOURCE_ROOT") == "$SOURCE_ROOT" && -f "$SOURCE_ROOT/.candidate" && $(cat "$SOURCE_ROOT/.candidate") == "$BIKE_REBUILD_ID" ]] || exit 2
fi

CONF_DIR="$PROJECT_ROOT/deploy/spark/conf"
HIVE_LIBS="$PROJECT_ROOT/deploy/spark/hive-client-libs"
LOG_DIR="$PROJECT_ROOT/logs"

# 2. 解析任务参数
if [[ $# -lt 1 ]]; then
    echo "Usage: bash scripts/run_spark.sh <job.py> [args]"
    exit 1
fi

JOB="$1"
shift

# 3. 检查必要文件
if [[ ! "$JOB" =~ ^[a-zA-Z0-9_-]+\.py$ ]]; then
    echo "[ERROR] Invalid job name: $JOB"
    exit 1
fi

mapfile -t MATCHES < <(find "$SOURCE_ROOT/src" -mindepth 2 -maxdepth 2 -type f -name "$JOB")
[[ ${#MATCHES[@]} -eq 1 ]] || { echo "[ERROR] Job not uniquely resolved: $JOB"; exit 1; }
JOB_PATH=${MATCHES[0]#"$SOURCE_ROOT/src/"}
for FILE in \
    "$SOURCE_ROOT/src/$JOB_PATH" \
    "$CONF_DIR/spark-defaults.conf" \
    "$CONF_DIR/log4j2.properties"
do
    if [[ ! -f "$FILE" ]]; then
        echo "[ERROR] Missing file: $FILE"
        exit 1
    fi
done

if ! compgen -G "$HIVE_LIBS/*.jar" > /dev/null; then
    echo "[ERROR] Hive client JARs not found"
    exit 1
fi

# 4. 创建本次任务的日志文件
mkdir -p "$LOG_DIR" || exit 1

LOG_FILE="$LOG_DIR/${JOB%.py}_$(date +%Y%m%d_%H%M%S)_$$.log"

echo "[START] Job: $JOB"
echo "[PARAM] $*"
echo "[LOG] $LOG_FILE"

START_TIME=$(date +%s)

# 提前完成sudo身份验证
sudo -v || exit 1

# Fail before creating a client when the cluster is stopped.
python3 - <<'PYREADY' || exit 1
import json,urllib.request
try:
    with urllib.request.urlopen('http://127.0.0.1:8080/json/',timeout=5) as f:
        workers=json.load(f).get('workers',[])
    if not any(w.get('state')=='ALIVE' for w in workers): raise RuntimeError('No ALIVE workers')
except Exception as e:
    raise SystemExit('[STOP] Spark cluster not ready: '+str(e)+'; use engineering offline entry or start existing services')
PYREADY

# 5. 提交Spark任务
sudo docker run --rm \
    --name spark-client \
    --hostname spark-client \
    --network bike-dw_bike-dw-net \
    --network hive-test-net \
    --cpus 1 \
    --memory 2g \
    -e PYTHONUNBUFFERED=1 \
    --mount type=bind,source=/usr/share/zoneinfo,target=/usr/share/zoneinfo,readonly \
    --mount "type=bind,source=$SOURCE_ROOT/src,target=/app/src,readonly" \
    --mount "type=bind,source=$SOURCE_ROOT/sql,target=/app/sql,readonly" \
    --mount "type=bind,source=$CONF_DIR/spark-defaults.conf,target=/opt/spark/conf/spark-defaults.conf,readonly" \
    --mount "type=bind,source=$CONF_DIR/log4j2.properties,target=/opt/spark/conf/log4j2.properties,readonly" \
    --mount "type=bind,source=$HIVE_LIBS,target=/opt/hive-client-libs,readonly" \
    bike-spark:3.5.8 \
    spark-submit \
    --properties-file /opt/spark/conf/spark-defaults.conf \
    --conf spark.ui.showConsoleProgress=false \
    "/app/src/$JOB_PATH" \
    "$@" 2>&1 | tee "$LOG_FILE" | awk '
        /^[0-9].*[[:space:]]INFO[[:space:]]/ {next}
        {print; fflush()}
    '

# 6. 获取任务执行状态
RESULT=$?

END_TIME=$(date +%s)
DURATION=$((END_TIME - START_TIME))

if [[ $RESULT -eq 0 ]]; then
    echo "[SUCCESS] $JOB completed"
else
    echo "[ERROR] $JOB failed, exit code: $RESULT"
fi

echo "[END] Duration: ${DURATION}s"
echo "[LOG] $LOG_FILE"

exit "$RESULT"