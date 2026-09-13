#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
for script in scripts/*.sh; do bash -n "$script"; done
bad=0
while IFS= read -r -d '' source; do
  if [[ -n "$(gofmt -l "$source")" ]]; then echo "gofmt required: $source" >&2; bad=1; fi
done < <(find . -path './.git' -prune -o -name '*.go' -print0)
[[ "$bad" == 0 ]] || exit 1
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
# Build the generator from the root module. Checking generated sources does not
# download or compile the separate examples module.
go build -o "$work/relaygen" ./cmd/relaygen
for project in quickstart payment workspace; do
  (cd "examples/$project/contracts" && "$work/relaygen" -file contracts.go -out relay_gen.go -check)
done
python3 scripts/check-public.py
python3 scripts/test_public.py
python3 scripts/test_setup.py
go vet ./...
go run ./cmd/relaylint ./examples/payment/services ./examples/workspace/services
go test -race ./...
if [[ "${RELAY_SQLITE_TEST:-0}" == 1 ]]; then
  go test -race -tags relay_sqlite_test ./...
fi
CGO_ENABLED=0 go test ./...
python3 scripts/test_package.py
