#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
source scripts/modules.sh
export GOWORK=off
export GOFLAGS="${GOFLAGS:-} -mod=readonly"
version=$(go env GOVERSION)
if ! [[ "$version" =~ ^go1\.(26|27)\.([0-9]+)$ ]] ||
   (( (BASH_REMATCH[1] == 26 && BASH_REMATCH[2] < 12) ||
      (BASH_REMATCH[1] == 27 && BASH_REMATCH[2] < 5) )); then
  echo "BLOCKED: $version. Use Go 1.26.12+ or 1.27.5+ within those two release lines." >&2
  exit 1
fi
command -v govulncheck >/dev/null || { echo 'Install govulncheck as described in docs/TESTING.md.' >&2; exit 1; }

# Keep the scanner and its go list subprocesses on the same SDK.
root=$(go env GOROOT)
export GOROOT="$root" PATH="$root/bin:$PATH" GOTOOLCHAIN=local
for module in . "${RELAY_EXTERNAL_MODULES[@]}"; do
  echo "=== scanning $module ($version) ==="
  (cd "$module"; govulncheck -show version -test -tags relay_sqlite_test,relay_payment_integration ./...)
done
