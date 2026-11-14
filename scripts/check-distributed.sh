#!/usr/bin/env bash
# Run inside the demo MySQL container, using the same accounts as the nodes.
set -euo pipefail

mysql_as_service() {
  mysql --defaults-extra-file=<(printf '[client]\npassword=%s\n' "$password") \
    -h127.0.0.1 -u "$user" -D "$service" -NB -e "$1"
}

if command -v relaykeys >/dev/null || [[ -e /run/secrets/private.key || -e /run/secrets/trusted.json ]]; then
  echo "MySQL has access to Relay signing material or the key generator" >&2
  exit 1
fi

run_ids=
for service in caller square sum; do
  if [[ -e "/demo/$service/private.key" || -e "/demo/$service/trusted.json" ]]; then
    echo "Unexpected signing material in the $service database volume" >&2
    exit 1
  fi
  IFS=':@' read -r user password _ <<< "$(cat "/demo/$service/mysql.dsn")"
  ids=$(mysql_as_service "SELECT run_id FROM relay_state WHERE service='$service' ORDER BY run_id")
  if [[ -z "$ids" || ( -n "$run_ids" && "$ids" != "$run_ids" ) ]]; then
    echo "Missing or inconsistent run IDs in $service" >&2
    exit 1
  fi
  run_ids=$ids

  for other in caller square sum; do
    [[ "$other" == "$service" ]] && continue
    if result=$(mysql_as_service "SELECT 1 FROM \`$other\`.relay_state LIMIT 1" 2>&1) ||
       [[ "$result" != "ERROR 1142 "* ]]; then
      echo "Expected MySQL to deny $service access to $other.relay_state" >&2
      exit 1
    fi
  done
done
