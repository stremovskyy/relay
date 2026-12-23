#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/../.."

export COMPOSE_PROJECT_NAME=relay-quickstart-$$
demo=examples/distributed
source examples/infra/host/compose-demo.sh

if [[ ${1:-} == --check ]]; then
  export CALLER_A_PORT=0 CALLER_B_PORT=0
fi

docker compose --progress quiet up --build --quiet-build --detach
start_chaos
if [[ ${1:-} == --check ]]; then
  GOWORK=off go test -mod=readonly -tags relay_demo -run '^TestDockerDemo$' -count=1 -timeout 4m -v . || {
    docker compose logs --no-color caller-a caller-b square sum
    exit 1
  }
  docker compose exec -T mysql bash -s < check-schemas.sh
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
