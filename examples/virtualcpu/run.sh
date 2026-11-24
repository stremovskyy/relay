#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export COMPOSE_PROJECT_NAME="relay-virtualcpu-$$"
random_key() { od -An -N32 -tx1 /dev/urandom | tr -d ' \n'; }
DB_PASSWORD=$(random_key)
RELAY_SECRET=$(random_key)
export DB_PASSWORD RELAY_SECRET
if [[ ${1:-} == --check ]]; then export CPU_PORT=0; fi

cleanup() {
  docker compose --progress quiet down --volumes
  docker image rm "$COMPOSE_PROJECT_NAME-cpu" "$COMPOSE_PROJECT_NAME-assembler" >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 0' INT TERM
docker compose --progress quiet build cpu assembler
docker compose --progress quiet up --no-build --detach --wait
address=$(docker compose port cpu 8080)
if [[ ${1:-} == --check ]]; then
  python3 check.py "http://$address" || {
    docker compose logs --tail 10
    exit 1
  }
else
  echo "Virtual CPU at http://$address   (Ctrl+C to remove the stack)"
  docker compose logs --follow cpu
fi
