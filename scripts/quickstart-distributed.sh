#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

root=$PWD
export COMPOSE_PROJECT_NAME=relay-quickstart-$$
RELAY_KEYS_DIR=$(mktemp -d)
export RELAY_KEYS_DIR
cleanup() {
  local status=$?
  cd "$root"
  docker compose -f examples/distributed/compose.yaml --progress quiet down --volumes --rmi local || status=1
  for file in caller.key square.key sum.key trusted.json; do
    if [[ -f "$RELAY_KEYS_DIR/$file" ]]; then rm "$RELAY_KEYS_DIR/$file"; fi
  done
  rmdir "$RELAY_KEYS_DIR"
  return "$status"
}
trap cleanup EXIT

# Keep the temporary directory private. Compose mounts only the files
# selected for each non-root service, even when its UID differs from ours.
if command -v go >/dev/null; then
  go run ./cmd/relaykeys -services caller,square,sum -out "$RELAY_KEYS_DIR"
else
  image=$(awk 'NR == 1 {print $2}' examples/distributed/Dockerfile)
  docker run --rm --network none --user "$(id -u):$(id -g)" -e GOCACHE=/tmp/cache \
    -v "$PWD:/src:ro" -v "$RELAY_KEYS_DIR:/out" -w /src "$image" \
    go run ./cmd/relaykeys -services caller,square,sum -out /out
fi
chmod 0444 "$RELAY_KEYS_DIR"/*

cd examples/distributed
docker compose --progress quiet up --build --quiet-build --detach
docker compose wait caller >/dev/null 2>&1 || { docker compose logs caller square sum; exit 1; }
docker compose logs --no-color square
docker compose logs --no-color sum
docker compose logs --no-color caller
docker compose exec -T mysql bash -s < ../../scripts/check-distributed.sh
