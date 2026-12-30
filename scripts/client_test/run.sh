#!/usr/bin/env bash
# Starts a server with a new database and uses it through common PostgreSQL
# drivers and ORMs. Usage: scripts/client_test/run.sh BINARY
#
# Needs curl, Python 3.12 or later, and Node.js. The clients are downloaded into
# build/client_test the first time. PORT and OBS_PORT choose other ports.
set -euo pipefail

binary=$(realpath "$1")
here=$(cd "$(dirname "$0")" && pwd)
cache=$here/../../build/client_test
port=${PORT:-25439} obs=${OBS_PORT:-28089}

mkdir -p "$cache"
cache=$(cd "$cache" && pwd)
if ! cmp -s "$here/requirements.txt" "$cache/installed.txt"; then
  python3 -m venv "$cache/py"
  "$cache/py/bin/pip" install -q -r "$here/requirements.txt"
  cp "$here/requirements.txt" "$cache/installed.txt"
fi
if ! cmp -s "$here/package.json" "$cache/package.json" || [ ! -d "$cache/node_modules" ]; then
  cp "$here/package.json" "$cache/"
  (cd "$cache" && npm install --silent --no-audit --no-fund)
fi
cp "$here"/*.js "$cache/" # they find node_modules next to them

work=$(mktemp -d)
server=
stop() {
  [ -z "$server" ] || { kill "$server"; wait "$server" || true; }
  rm -rf "$work"
}
trap stop EXIT
cd "$work"
printf 'server:\n  port: %s\n  observability_port: %s\nstorage:\n  data_dir: %s/data\n' "$port" "$obs" "$work" > veridicaldb.yaml
export VERIDICALDB_DEFAULT_ADMIN_PASSWORD=adminpw
"$binary" init data > /dev/null
echo 'CREATE DATABASE app; CREATE DATABASE db_django; CREATE DATABASE db_pandas; CREATE DATABASE db_node;' | "$binary" > setup.log 2>&1
"$binary" --serve > server.log 2>&1 &
server=$!
for _ in $(seq 100); do
  curl -s "localhost:$obs/health" > /dev/null && break
  sleep 0.1
done

names=() pids=()
try() {
  local name=$1
  shift
  "$@" > "$name.out" 2>&1 &
  names+=("$name") pids+=($!)
}
for driver in psycopg psycopg2 pg8000 asyncpg sa_psycopg sa_psycopg2; do
  try "$driver" "$cache/py/bin/python" "$here/drivers.py" "$driver" "$port"
done
try django "$cache/py/bin/python" "$here/django_orm.py" "$port"
try pandas "$cache/py/bin/python" "$here/pandas_alembic.py" "$port"
try node_pg node "$cache/node_pg.js" "$port"
try node_orms node "$cache/orms.js" "$port"

failed=0
for i in "${!names[@]}"; do
  if wait "${pids[$i]}"; then
    echo "ok    ${names[$i]}"
  else
    echo "FAIL  ${names[$i]}"
    cat "${names[$i]}.out"
    failed=1
  fi
done
exit $failed
