#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
go build -o "$work/relaygen" ./cmd/relaygen
for project in quickstart payment workspace; do
  (cd "examples/$project/contracts" && "$work/relaygen" -file contracts.go -out relay_gen.go)
done
