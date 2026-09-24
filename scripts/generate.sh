#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
go build -o "$work/relaygen" ./cmd/relaygen
for project in payment workspace; do
  (cd "examples/$project/contracts" && "$work/relaygen" "$@")
done
