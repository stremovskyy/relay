#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
export COMPOSE_PROJECT_NAME="relay-virtualcpu-$$"
random_key() { od -An -N32 -tx1 /dev/urandom | tr -d ' \n'; }
DB_PASSWORD=$(random_key)
RELAY_SECRET=$(random_key)
export DB_PASSWORD RELAY_SECRET
if [[ ${1:-} == --check ]]; then export CPU_PORT=0; fi

# The host owns Docker. The controller can only request a count for one
# of these gate services in this disposable Compose project.
scale_gates() {
  local request gate replicas ticket status
  while request=$(docker compose --progress quiet exec -T redis redis-cli --raw BLPOP virtualcpu:scale 0); do
    read -r gate replicas ticket <<< "${request##*$'\n'}"
    case "$gate" in
      and|or|xor|not|nand|nor|xnor|mux|shift|reg) ;;
      *) continue ;;
    esac
    [[ $replicas =~ ^[1-4]$ && $ticket =~ ^[A-Z2-7]{26}$ ]] || continue
    status=failed
    if docker compose --progress quiet up --no-build --no-deps --no-recreate -d --scale "$gate=$replicas" "$gate"; then
      status=ok
    fi
    docker compose --progress quiet exec -T redis redis-cli SET "virtualcpu:scaled:$ticket" "$status" EX 60 >/dev/null
  done
}

cleanup() {
  if [[ -n ${scaler:-} ]]; then kill "$scaler" 2>/dev/null || true; fi
  docker compose --progress quiet down --volumes
  docker image rm "$COMPOSE_PROJECT_NAME-cpu" "$COMPOSE_PROJECT_NAME-assembler" >/dev/null 2>&1 || true
}
trap cleanup EXIT
trap 'exit 0' INT TERM
docker compose --progress quiet build cpu assembler
docker compose --progress quiet up --no-build --detach --wait
address=$(docker compose port cpu 8080)
scale_gates &
scaler=$!
if [[ ${1:-} == --check ]]; then
  python3 check.py "http://$address" || {
    docker compose logs --tail 10
    exit 1
  }
else
  echo "Virtual CPU at http://$address   (Ctrl+C to remove the stack)"
  docker compose logs --follow cpu
fi
