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
  rm -f "${RELAY_KEYS_DIR:?}"/{caller.key,square.key,sum.key,trusted.json}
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
if [[ ${1:-} == --check ]]; then
  export CALLER_A_PORT=0 CALLER_B_PORT=0
fi

docker compose --progress quiet up --build --quiet-build --detach
if [[ ${1:-} == --check ]]; then
  python3 ../../scripts/check-callers.py || {
    docker compose logs --no-color caller-a caller-b square sum
    exit 1
  }
  docker compose exec -T mysql bash -s < ../../scripts/check-distributed.sh
  exit
fi

a=$(docker compose port caller-a 8080)
b=$(docker compose port caller-b 8080)
cat <<EOF
Both callers are running. Try these in another terminal.

curl -i -H 'Idempotency-Key: example-1' -H 'Content-Type: application/json' -d '[5,12]' http://$a/runs
curl http://$b/runs/RUN_ID

Replace RUN_ID with the returned id. Press Ctrl+C here to remove the demo.
EOF
trap 'exit 0' INT
docker compose logs --follow square sum caller-a caller-b
