#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export MEC360_ROOT="$PWD"
export MEC360_PYTHON="$PWD/.venv/bin/python"
if [[ ! -x "$MEC360_PYTHON" ]]; then
  echo "Run scripts/run_lab.sh first." >&2
  exit 1
fi
"$MEC360_PYTHON" -c 'from mec360.cloud import ensure_billing_disabled; ensure_billing_disabled(); print("Billing verified disabled")'

if [[ ! -x .airflow-venv/bin/airflow ]]; then
  python3 -m venv .airflow-venv
  airflow_version=3.2.1
  python_version=$(.airflow-venv/bin/python -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
  constraint_url="https://raw.githubusercontent.com/apache/airflow/constraints-${airflow_version}/constraints-${python_version}.txt"
  if command -v uv >/dev/null; then
    uv pip install --python .airflow-venv/bin/python "apache-airflow==${airflow_version}" --constraint "$constraint_url"
  else
    .airflow-venv/bin/python -m pip install "apache-airflow==${airflow_version}" --constraint "$constraint_url"
  fi
fi
# Standalone launches scheduler, triggerer and API server by the bare `airflow` name.
export PATH="$PWD/.airflow-venv/bin:$PATH"
export AIRFLOW_HOME="$PWD/data/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export AIRFLOW__CORE__LOAD_EXAMPLES=False
export AIRFLOW__CORE__PARALLELISM=2
export AIRFLOW__CORE__MAX_ACTIVE_TASKS_PER_DAG=1
export AIRFLOW__API__HOST=127.0.0.1
export AIRFLOW__API__PORT=8088
export AIRFLOW__API__BASE_URL=http://127.0.0.1:8088
export AIRFLOW__CORE__EXECUTION_API_SERVER_URL=http://127.0.0.1:8088/execution/
if [[ "$(uname -s)" == Darwin ]]; then
  export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
  export PATH="$JAVA_HOME/bin:$PATH"
fi
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_SUBMIT_ARGS="--driver-memory 512m pyspark-shell"
mkdir -p data/logs
"$MEC360_PYTHON" -m uvicorn mec360.api:app --host 127.0.0.1 --port 0 >data/logs/airflow-source-api.log 2>&1 &
api_pid=$!
cleanup_api() {
  kill -TERM "$api_pid" 2>/dev/null || true
  wait "$api_pid" 2>/dev/null || true
}
trap cleanup_api EXIT
trap 'exit 143' TERM
trap 'exit 130' INT
export MEC360_API_URL=""
for attempt in {1..30}; do
  if ! kill -0 "$api_pid" 2>/dev/null; then
    tail -30 data/logs/airflow-source-api.log >&2
    exit 1
  fi
  MEC360_API_URL=$(sed -nE 's/.*Uvicorn running on (http:\/\/127\.0\.0\.1:[0-9]+).*/\1/p' data/logs/airflow-source-api.log | tail -1)
  if [[ -n "$MEC360_API_URL" ]] && curl --max-time 2 -fsS "$MEC360_API_URL/health" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
[[ -n "$MEC360_API_URL" ]]
curl --max-time 2 -fsS "$MEC360_API_URL/health" >/dev/null
echo "Source API ready: $MEC360_API_URL"
echo "Airflow UI: http://127.0.0.1:8088"
.airflow-venv/bin/airflow standalone
