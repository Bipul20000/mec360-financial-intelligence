#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

if [[ ! -x .venv/bin/python ]]; then
  python3 -m venv .venv
fi
.venv/bin/python -m pip install -e '.[dev,cloud,spark]' -c requirements-lab.lock

# Fail before starting any services or uploading artifacts if billing cannot be verified.
.venv/bin/python -c 'from mec360.cloud import ensure_billing_disabled; ensure_billing_disabled(); print("Billing verified disabled")'
# Use the installed supported JDK explicitly; do not inherit an unrelated IDE JVM.
if [[ "$(uname -s)" == Darwin ]]; then
  export JAVA_HOME="$(/usr/libexec/java_home -v 17)"
  export PATH="$JAVA_HOME/bin:$PATH"
fi
java -version
export SPARK_LOCAL_IP=127.0.0.1
export PYSPARK_SUBMIT_ARGS="--driver-memory 512m pyspark-shell"
mkdir -p data/logs
.venv/bin/python -m uvicorn mec360.api:app --host 127.0.0.1 --port 0 >data/logs/source-api.log 2>&1 &
api_pid=$!
trap 'kill "$api_pid" 2>/dev/null || true' EXIT
api_url=""
for attempt in {1..30}; do
  if ! kill -0 "$api_pid" 2>/dev/null; then
    tail -30 data/logs/source-api.log >&2
    exit 1
  fi
  api_url=$(sed -nE 's/.*Uvicorn running on (http:\/\/127\.0\.0\.1:[0-9]+).*/\1/p' data/logs/source-api.log | tail -1)
  if [[ -n "$api_url" ]] && curl -fsS "$api_url/health" >/dev/null 2>&1; then
    break
  fi
  sleep 1
done
if [[ -z "$api_url" ]]; then
  tail -30 data/logs/source-api.log >&2
  echo "No listening API address detected." >&2
  exit 1
fi
curl -fsS "$api_url/health" >/dev/null
echo "Source API ready: $api_url"
.venv/bin/python -m mec360.batch all --date "${1:-2026-12-28}" --orders 1000 --revision "${2:-1}" --api "$api_url"
