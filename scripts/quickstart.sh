#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

command -v go >/dev/null || { echo 'Install Go 1.26+ to run the examples.' >&2; exit 1; }
if ! docker compose version >/dev/null 2>&1 || ! docker info >/dev/null 2>&1; then
  echo 'Start Docker with Compose v2+, or try the Go-only test with go test -v quickstart_test.go' >&2
  exit 1
fi

host=${DOCKER_HOST:-$(docker context inspect --format '{{.Endpoints.docker.Host}}')}
case "$host" in
  unix://*|npipe://*) ;;
  *) echo 'Use a local Docker socket for the disposable examples.' >&2; exit 1 ;;
esac

work=$(mktemp -d "${TMPDIR:-/tmp}/relay-quickstart-XXXXXXXX")
project=$(basename "$work" | tr '[:upper:]' '[:lower:]')
export RELAY_REDIS_PORT=0 RELAY_MYSQL_PORT=0
compose() {
  docker compose --env-file /dev/null -p "$project" -f examples/compose.yaml "$@"
}
quiet_compose() {
  if ! compose "$@" >"$work/compose.log" 2>&1; then
    cat "$work/compose.log" >&2
    return 1
  fi
}
cleanup() {
  local code=$?
  quiet_compose down --volumes --timeout 5 || code=1
  rm -rf "$work"
  exit "$code"
}
trap cleanup EXIT

echo "Starting temporary MySQL and Redis ($project)..."
quiet_compose up -d --wait --wait-timeout 180

mysql=$(compose port mysql 3306)
redis=$(compose port redis 6379)
if [[ ! $mysql =~ ^127\.0\.0\.1:[0-9]+$ || ! $redis =~ ^127\.0\.0\.1:[0-9]+$ ]]; then
  echo 'Expected local Docker ports on 127.0.0.1. Check your Docker context.' >&2
  exit 1
fi
export RELAY_ENV_FILE=- RELAY_TENANT=example RELAY_NAMESPACE=quickstart GOWORK=off
export MYSQL_DSN="relay:local-relay-only@tcp($mysql)/relay_examples?parseTime=true&timeout=5s&readTimeout=10s&writeTimeout=10s"
export REDIS_URL="redis://$redis/0"
RELAY_HMAC_KEY=$(od -An -N32 -tx1 /dev/urandom | tr -d ' \n')
export RELAY_HMAC_KEY

run() { go -C examples run -mod=readonly "$@"; }
run ./internal/setup
case "${1:-quickstart}" in
  quickstart)
    echo "Computing the sum of squares with two workers"
    run ./quickstart

    echo "Starting a run with the publisher offline"
    go -C examples build -mod=readonly -o "$work/restart" ./restart
    run_id=$("$work/restart")
    echo "Resuming $run_id in a new process"
    "$work/restart" -run "$run_id"
    ;;
  batch)
    echo "Squaring [4 1 3 2] with one retry for 3"
    run ./batch
    ;;
  webhook)
    echo "Delivering the same approval twice"
    run ./webhook
    ;;
  workspace)
    echo "Preparing storage and search in parallel"
    run ./workspace
    ;;
  payment)
    echo "Testing checkout against local gateways"
    go -C examples test -mod=readonly -v -count=1 -tags relay_payment_integration -run '^TestPaymentIntegration$' ./payment
    ;;
  *) echo "Unknown example: $1" >&2; exit 2 ;;
esac
