#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."

case ${1:-} in
  genesis) services=caller,tree,gravity ;;
  prism) services=caller,camera,trace,film,mirror,vector,scalar ;;
  *) echo "usage: $0 genesis|prism [--check]" >&2; exit 2 ;;
esac

export COMPOSE_PROJECT_NAME="relay-$1-$$"
demo=examples/$1
source scripts/compose-demo.sh

docker compose --progress quiet up --build --quiet-build --detach
start_chaos
trap 'exit 0' INT

if [[ ${2:-} == --check ]]; then
  python3 "$root/scripts/check-$1.py" || {
    IFS=, read -ra roles <<< "$services"
    docker compose logs --tail 20 "${roles[@]}"
    exit 1
  }
else
  python3 "$root/scripts/$1.py"
fi
