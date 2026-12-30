#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p data
password_file=data/metabase-db-password
if [[ ! -s "$password_file" ]]; then
  (umask 077; openssl rand -hex 32 > "$password_file")
fi
export MEC360_METABASE_DB_PASSWORD="$(< "$password_file")"
echo "Metabase UI: http://127.0.0.1:3001 (allow time for initialization)"
# exec keeps the launcher PID and ownership tag valid until Compose finishes.
exec docker compose --project-name mec360 up -d
