#!/usr/bin/env bash
set -euo pipefail
if [[ -n "${RELAY_ENV_FILE:-}" && "$RELAY_ENV_FILE" != '-' ]]; then
  RELAY_ENV_FILE=$(python3 -c 'import os,sys; print(os.path.abspath(sys.argv[1]))' "$RELAY_ENV_FILE")
  export RELAY_ENV_FILE
fi
cd "$(dirname "$0")/.."
usage() { echo 'Usage: scripts/setup-examples.sh [--no-containers]'; }
containers=1
case "${1:-}" in
  '') ;;
  --no-containers) containers=0 ;;
  -h|--help) usage; exit 0 ;;
  *) usage >&2; exit 2 ;;
esac
[[ $# -le 1 ]] || { usage >&2; exit 2; }
command -v python3 >/dev/null || { echo 'Python 3 is required for local setup.' >&2; exit 1; }
command -v go >/dev/null || { echo 'Go 1.26 or later is required.' >&2; exit 1; }
# Do not ask an older bootstrap Go to resolve a module with a newer directive.
go_version=$(GOTOOLCHAIN=local go env GOVERSION)
python3 - "$go_version" <<'PY'
import re,sys
m=re.search(r'go(\d+)\.(\d+)',sys.argv[1])
if not m or tuple(map(int,m.groups())) < (1,26):
    raise SystemExit('Go 1.26 or later is required to compile the native examples; found '+sys.argv[1])
PY
if [[ "${RELAY_ENV_FILE:-}" == '-' ]]; then
  echo 'Using process environment (RELAY_ENV_FILE=-).'
else
  python3 scripts/init-example-env.py --file "${RELAY_ENV_FILE:-examples/.env}"
fi
# Resolve only the pinned modules, without editing the checkout.
export GOWORK=off
export GOFLAGS="${GOFLAGS:-} -mod=readonly"
(cd examples && go build ./... && go mod verify)
if [[ "$containers" == 1 ]]; then
  command -v docker >/dev/null || { echo 'Docker Compose is required; use --no-containers for your own local Redis/MySQL.' >&2; exit 1; }
  # Only the Go programs read application configuration. Keep Compose project
  # selection independent of entries such as COMPOSE_FILE in that file.
  (cd examples && docker compose --env-file /dev/null -f compose.yaml up -d --wait --wait-timeout 180)
fi
(cd examples && go run ./internal/setup)
(cd examples && go run ./quickstart -check)
echo 'Local setup complete. Run go -C examples run ./quickstart or make examples from the repository root.'
