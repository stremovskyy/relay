#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../../.."

case ${1:-} in
  genesis) services=caller,tree,gravity; port=${GENESIS_PORT:-8090} ;;
  prism) services=caller,camera,trace,film,mirror,vector,scalar; port=${PRISM_PORT:-8092} ;;
  *) echo "usage: $0 genesis|prism [--check]" >&2; exit 2 ;;
esac

export COMPOSE_PROJECT_NAME="relay-$1-$$"
demo=examples/$1
source examples/infra/host/compose-demo.sh

docker compose --progress quiet up --build --quiet-build --detach
start_chaos
if [[ ${2:-} == --check ]]; then
  GOWORK=off go test -mod=readonly -tags relay_demo -run '^TestDockerDemo$' -count=1 -timeout 10m -v . || {
    IFS=, read -ra roles <<< "$services"
    docker compose logs --tail 20 "${roles[@]}"
    exit 1
  }
else
  "$demo_host" dashboard "$port"
fi
