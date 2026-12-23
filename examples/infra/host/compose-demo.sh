#!/usr/bin/env bash
# Source from a demo launcher in the repository root.
# The project gets a private directory for its short-lived signing keys.
root=$PWD
unset RELAY_KEYS_DIR
source examples/infra/host/chaos.sh
cleanup() {
  local status=$?
  stop_chaos
  cd "$root"
  if [[ -n ${RELAY_KEYS_DIR:-} && -d $RELAY_KEYS_DIR ]]; then
    docker compose -f "$root/$demo/compose.yaml" --progress quiet down --volumes --rmi local || status=1
    rm -f "$RELAY_KEYS_DIR"/*.key "$RELAY_KEYS_DIR/trusted.json"
    rmdir "$RELAY_KEYS_DIR"
  fi
  remove_host
  return "$status"
}
trap cleanup EXIT
trap 'exit 0' INT TERM

# Keep the temporary directory private. Compose mounts only the files
# selected for each non-root service, even when its UID differs from ours.
prepare_host
export RELAY_KEYS_DIR="$demo_dir/keys"
mkdir -m 700 "$RELAY_KEYS_DIR"
"$demo_host" keys "$RELAY_KEYS_DIR"
chmod 0444 "$RELAY_KEYS_DIR"/*

cd "$demo"
