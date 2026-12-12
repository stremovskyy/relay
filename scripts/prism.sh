#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
export COMPOSE_PROJECT_NAME=relay-prism-$$
demo=examples/prism
services=caller,camera,trace,film,mirror,vector,scalar
source scripts/compose-demo.sh

docker compose --progress quiet up --build --quiet-build --detach
start_chaos
trap 'exit 0' INT
if [[ ${1:-} == --check ]]; then
  python3 "$root/scripts/check-prism.py" || {
    docker compose logs --tail 20 caller camera trace film mirror vector scalar
    exit 1
  }
else
  python3 "$root/scripts/prism.py"
fi
