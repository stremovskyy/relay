#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_PROJECT_NAME=relay-genesis-$$
demo=examples/genesis
services=caller,tree,gravity
source scripts/compose-demo.sh

docker compose --progress quiet up --build --quiet-build --detach
start_chaos
trap 'exit 0' INT
if [[ ${1:-} == --check ]]; then
  python3 "$root/scripts/check-genesis.py" || {
    docker compose logs --tail 20 caller tree gravity
    exit 1
  }
else
  python3 "$root/scripts/genesis.py"
fi
