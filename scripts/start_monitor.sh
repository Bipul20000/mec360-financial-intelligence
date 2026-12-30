#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
# Run in a separate Terminal from Airflow. No Spark or Airflow dependency.
exec .venv/bin/python -m mec360.watchdog --loop --cloud "$@"
