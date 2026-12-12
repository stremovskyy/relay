#!/usr/bin/env bash
# Source from a demo launcher in the repository root.
# The project gets a private directory for its short-lived signing keys.
root=$PWD
source scripts/chaos.sh
RELAY_KEYS_DIR=$(mktemp -d)
export RELAY_KEYS_DIR
cleanup() {
  local status=$?
  stop_chaos
  cd "$root"
  docker compose -f "$root/$demo/compose.yaml" --progress quiet down --volumes --rmi local || status=1
  rm -f "${RELAY_KEYS_DIR:?}"/*.key "$RELAY_KEYS_DIR/trusted.json"
  rmdir "$RELAY_KEYS_DIR"
  return "$status"
}
trap cleanup EXIT

# Keep the temporary directory private. Compose mounts only the files
# selected for each non-root service, even when its UID differs from ours.
if command -v go >/dev/null; then
  go run ./cmd/relaykeys -services "$services" -out "$RELAY_KEYS_DIR"
else
  image=$(awk 'NR == 1 {print $2}' examples/infra/Dockerfile)
  docker run --rm --network none --user "$(id -u):$(id -g)" -e GOCACHE=/tmp/cache \
    -v "$PWD:/src:ro" -v "$RELAY_KEYS_DIR:/out" -w /src "$image" \
    go run ./cmd/relaykeys -services "$services" -out /out
fi
chmod 0444 "$RELAY_KEYS_DIR"/*

cd "$demo"
