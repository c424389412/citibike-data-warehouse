#!/usr/bin/env bash
set -euo pipefail
ROOT=$(cd "$(dirname "$(realpath "$0")")/../.." && pwd)
source "$ROOT/config/runtime.conf"
export BIKE_PROJECT_ROOT="$ROOT"
export BIKE_AIRFLOW_HOME="$HOME/.bike-airflow"
export AIRFLOW_HOME="$BIKE_AIRFLOW_HOME"
export AIRFLOW__CORE__DAGS_FOLDER="$ROOT/engineering/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__DAGS_ARE_PAUSED_AT_CREATION=True
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__CORE__PARALLELISM=1
export AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=1
export AIRFLOW__DAG_PROCESSOR__PARSING_PROCESSES=1
export AIRFLOW__SCHEDULER__MAX_TIS_PER_QUERY=1
export AIRFLOW__API__HOST="$BIKE_AIRFLOW_HOST"
export AIRFLOW__API__PORT="$BIKE_AIRFLOW_PORT"
export AIRFLOW__API__WORKERS=1
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL="http://$BIKE_AIRFLOW_HOST:$BIKE_AIRFLOW_PORT/execution/"
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS=admin:admin
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_ALL_ADMINS=False
export PATH="$HOME/venvs/bike-airflow/bin:$PATH"
umask 077
exec "$HOME/venvs/bike-airflow/bin/airflow" "$@"
