#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/modules.sh
mode=${1:---integration}
[[ "$mode" == --compile || "$mode" == --integration ]] || {
  echo 'usage: check-external.sh [--compile|--integration]' >&2; exit 2;
}
for module in "${RELAY_EXTERNAL_MODULES[@]}"; do
  [[ -s "$module/go.sum" ]] || {
    echo "Missing $module/go.sum. Run make bootstrap-external and review the dependency changes." >&2
    exit 1
  }
done
if [[ "$mode" == --integration ]]; then
  for name in REDIS_ADDR MYSQL_DSN POSTGRES_DSN KAFKA_BROKERS; do
    [[ -n "${!name:-}" ]] || { echo "Set $name to run integration tests." >&2; exit 1; }
  done
fi
command -v python3 >/dev/null
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
export GOWORK=off
export GOFLAGS="${GOFLAGS:-} -mod=readonly"
for module in "${RELAY_EXTERNAL_MODULES[@]}"; do
  echo "=== verifying $module ($mode) ==="
  name=${module//\//-}
  (
    cd "$module"
    go mod verify
    go vet ./...
    if [[ "$mode" == --compile ]]; then
      # Build test binaries without running env-dependent integration tests.
      go test -race -run '^$' ./...
    else
      if ! go test -race -count=1 -json ./... >"$work/$name.jsonl"; then
        python3 - "$work/$name.jsonl" <<'FAIL'
import json, sys
for line in open(sys.argv[1]):
    record = json.loads(line)
    if record.get('Output'):
        print(record['Output'], file=sys.stderr, end='')
FAIL
        exit 1
      fi
    fi
  )
  if [[ "$mode" == --integration ]]; then
    python3 - "$work/$name.jsonl" <<'CHECK'
import json, sys
rows=[json.loads(s) for s in open(sys.argv[1]) if s.strip()]
skipped=[r for r in rows if r.get('Action')=='skip' and r.get('Test')]
if skipped:
    raise SystemExit('BLOCKED: skipped tests: '+', '.join(r['Test'] for r in skipped))
print('PASS:', sum(r.get('Action')=='pass' and bool(r.get('Test')) for r in rows), 'test records')
CHECK
  fi
done
printf '\nPassed %s for %d modules\n' "$mode" "${#RELAY_EXTERNAL_MODULES[@]}"
