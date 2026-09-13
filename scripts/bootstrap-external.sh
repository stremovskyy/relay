#!/usr/bin/env bash
# Updates go.mod and go.sum in each nested module.
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/modules.sh
for module in "${RELAY_EXTERNAL_MODULES[@]}"; do
  echo "=== resolving $module ==="
  (cd "$module"; go mod tidy; go mod verify)
done
printf '\nReview changes to go.mod and go.sum before committing.\n'
