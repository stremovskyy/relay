#!/usr/bin/env bash
set -euo pipefail
if [[ -n "${RELAY_ENV_FILE:-}" && "$RELAY_ENV_FILE" != '-' ]]; then
  RELAY_ENV_FILE=$(python3 -c 'import os,sys; print(os.path.abspath(sys.argv[1]))' "$RELAY_ENV_FILE")
  export RELAY_ENV_FILE
fi
cd "$(dirname "$0")/.."
[[ $# == 0 ]] || { echo 'Usage: scripts/smoke-examples.sh' >&2; exit 2; }
# The Go commands parse .env as data. Never source it in the shell.
[[ -s examples/go.sum ]] || { echo 'Dependencies not initialized: run make setup (or resolve the examples module for external services).' >&2; exit 1; }
command -v python3 >/dev/null
work=$(mktemp -d)
mkdir -p "$work/bin" "$work/results" "$work/logs"
pids=()
stop_workers() {
  # Bash 3.2 on macOS treats an empty array as unset with nounset.
  if (( ${#pids[@]} == 0 )); then return 0; fi
  for pid in "${pids[@]}"; do kill "$pid" 2>/dev/null || true; done
  for pid in "${pids[@]}"; do wait "$pid" 2>/dev/null || true; done
  pids=()
}
cleanup() {
  code=$?
  stop_workers
  if [[ "$code" != 0 ]]; then
    for log in "$work/logs/"*; do [[ -f "$log" ]] && { echo "=== $log ===" >&2; tail -50 "$log" >&2; }; done
  fi
  if [[ -n "${RELAY_EXAMPLE_RESULTS:-}" ]]; then
    mkdir -p "$RELAY_EXAMPLE_RESULTS"
    cp -R "$work/results" "$work/logs" "$RELAY_EXAMPLE_RESULTS/"
  fi
  rm -rf "$work"
  exit "$code"
}
trap cleanup EXIT
export GOWORK=off
names=(quickstart batch workspace webhook restart)
(cd examples; go test -mod=readonly ./...; go vet -mod=readonly ./...; go build -mod=readonly ./...)
for name in "${names[@]}"; do
  (cd examples; go build -mod=readonly -o "$work/bin/$name" "./$name")
done
nonce=$(python3 -c 'import uuid; print(uuid.uuid4().hex[:16])')
export RELAY_TENANT="integration-$nonce"
namespace() { export RELAY_NAMESPACE="check-$nonce-$1"; }
worker() {
  local name=$1 service=$2
  "$work/bin/$name" -service "$service" >"$work/logs/$name-$service.log" 2>&1 &
  pids+=("$!")
}
run() { local name=$1; shift; "$@" >"$work/results/$name.json"; }
id() { python3 -c 'import json,sys; print(json.load(open(sys.argv[1]))["id"])' "$work/results/$1.json"; }

namespace quickstart
"$work/bin/quickstart" -check
(cd examples/quickstart && "$work/bin/quickstart" -check)
# The normal examples print just the answer. Separate clients return the
# journal snapshot so that we can check the run identity and attempts.
[[ "$("$work/bin/quickstart")" == $'square [3 4] -> [9 16]\nsum [9 16] -> 25' ]]
[[ "$(cd examples/quickstart && "$work/bin/quickstart" -a -5 -b 12)" == $'square [-5 12] -> [25 144]\nsum [25 144] -> 169' ]]

if env REDIS_URL= RELAY_HMAC_KEY= MYSQL_DSN= "$work/bin/quickstart" >"$work/logs/missing.log" 2>&1; then
  echo 'FAIL: missing infrastructure accepted' >&2; exit 1
fi
grep -q 'MYSQL_DSN, REDIS_URL, RELAY_HMAC_KEY' "$work/logs/missing.log"

worker quickstart squares
worker quickstart totals
run quickstart env REDIS_URL= RELAY_HMAC_KEY= "$work/bin/quickstart" -client -key calculation
run quickstart-repeat "$work/bin/quickstart" -client -key calculation
if "$work/bin/quickstart" -client -key calculation -a 5 >"$work/logs/conflict.log" 2>&1; then
  echo 'FAIL: conflicting idempotency key accepted' >&2; exit 1
fi
grep -q 'idempotency conflict' "$work/logs/conflict.log"
stop_workers
python3 - "$work/results" <<'PY'
import json,pathlib,sys
p=pathlib.Path(sys.argv[1])
a=json.loads((p/'quickstart.json').read_text())
b=json.loads((p/'quickstart-repeat.json').read_text())
if a['state']!='SUCCEEDED' or a['result']!={'squares':[9,16],'total':25} or not a['id'] or a['id']!=b['id']:
    raise SystemExit('FAIL: quickstart result or idempotency')
if len(a['steps'])!=4 or any(s['state']!='succeeded' for s in a['steps'].values()):
    raise SystemExit('FAIL: expected the collection, both squares and their sum')
if b['result']!=a['result'] or b['steps']!=a['steps']:
    raise SystemExit('FAIL: replay changed the calculation')
print(a['result'])
PY

namespace simple
[[ "$("$work/bin/batch")" == "[16 1 9 4]" ]]
[[ "$("$work/bin/webhook")" == "APPROVED" ]]
[[ "$("$work/bin/workspace")" == "Active workspace "* ]]
first=$("$work/bin/restart")
[[ "${#first}" == 64 ]]
[[ "$("$work/bin/restart" -run "$first")" == "RELAY / resumed" ]]

namespace batch
worker batch calculator
run batch-retry "$work/bin/batch" -client
stop_workers

namespace workspace
for role in workspaces storage search notifications; do
  worker workspace "$role"
done
# Wait returns the active workspace. Check notification delivery separately.
for ((attempt=0; attempt<60; attempt++)); do
  run workspace "$work/bin/workspace" -client -key create
  if python3 - "$work/results/workspace.json" <<'PY'
import json, sys
steps=json.load(open(sys.argv[1]))['steps'].values()
raise SystemExit(0 if any(s.get('after_success') and s['state']=='succeeded' for s in steps) else 1)
PY
  then break; fi
  sleep 0.5
done
stop_workers

namespace webhook
# Signal twice before either worker starts. Reopen the original request.
run webhook-early "$work/bin/webhook" -client -key document -submit
worker webhook approvals
worker webhook documents
run webhook "$work/bin/webhook" -client -key document
stop_workers

namespace restart
worker restart prepare
# The first process checks the local step before it returns the ID.
run restart-pending "$work/bin/restart" -client
restart=$(id restart-pending)
stop_workers
worker restart prepare
worker restart publish
run restart-resumed "$work/bin/restart" -client -run "$restart"
stop_workers

# Only loopback HTTP test endpoints receive payment requests.
(cd examples && go test -mod=readonly -count=1 -tags relay_payment_integration -run '^TestPaymentIntegration$' ./payment)

python3 - "$work/results" <<'PY'
import json, pathlib, sys
root=pathlib.Path(sys.argv[1])
d={p.stem:json.loads(p.read_text()) for p in root.glob('*.json')}
def require(ok, msg):
    if not ok: raise SystemExit('FAIL: '+msg)
for name in ('quickstart','quickstart-repeat','batch-retry','workspace','webhook','restart-resumed'):
    require(d[name]['state']=='SUCCEEDED', name+' state')
require(d['batch-retry']['result']==[16,1,9,4], 'ordered batch')
require(sum(v['attempt']>1 for v in d['batch-retry']['steps'].values())==1, 'one retry')
require(d['workspace']['result']['id'], 'workspace publication')
a=[v for v in d['workspace']['steps'].values() if v.get('after_success')]
require(a and all(v['state']=='succeeded' for v in a), 'workspace notification persisted')
require(d['webhook-early']['id']==d['webhook']['id'] and d['webhook-early']['state']!='SUCCEEDED', 'signal before startup')
require(d['webhook']['result']=='APPROVED', 'duplicate signal result')
require(d['restart-pending']['id']==d['restart-resumed']['id'], 'restart retained identity')
require(d['restart-pending']['state']!='SUCCEEDED', 'publication waited for its worker')
require(d['restart-resumed']['result']=='RELAY / resumed', 'restart output')
summary={'status':'PASS','backends':['Redis / Asynq','MySQL'],
         'examples':['quickstart','batch','workspace','webhook','restart'],
         'payment':'three workers with loopback HTTP test servers',
         'external_payment_gateways_called':False}
(root/'summary.json').write_text(json.dumps(summary,indent=2)+'\n')
print(json.dumps(summary,indent=2))
PY
