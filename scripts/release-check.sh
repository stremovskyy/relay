#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/modules.sh
export GOWORK=off
export GOFLAGS="${GOFLAGS:-} -mod=readonly"
blocked=0
block() { printf 'BLOCKED: %s\n' "$*" >&2; blocked=1; }
version=$(cat VERSION)
[[ "$version" =~ ^0\.1\.0(-rc\.[1-9][0-9]*)?$ ]] || block 'unexpected VERSION; review the release policy'
[[ -s LICENSE ]] || block 'LICENSE is missing or empty'
./scripts/check-security.sh
for module in "${RELAY_EXTERNAL_MODULES[@]}"; do
  [[ -s "$module/go.sum" ]] || block "missing verified $module/go.sum"
done
for name in REDIS_ADDR REDIS_URL RELAY_HMAC_KEY MYSQL_DSN POSTGRES_DSN KAFKA_BROKERS; do
  [[ -n "${!name:-}" ]] || block "$name is required for integration tests"
done
[[ "${RELAY_DOMAIN_REVIEW_APPROVED:-}" == "$version" ]] || block 'domain integrations/recovery/backup review not approved for this VERSION; see docs/RELEASING.md'
[[ "$blocked" == 0 ]] || exit 1
RELAY_SQLITE_TEST=1 ./scripts/check.sh
./scripts/smoke-examples.sh
./scripts/check-external.sh --integration
python3 scripts/check-consumer.py
echo "Release checks passed for $version."
