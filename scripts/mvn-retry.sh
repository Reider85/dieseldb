#!/usr/bin/env bash
# Retry Maven only on Maven Central transport failures (HTTP 429 and build
# extension resolution). Real compilation/test failures are returned as-is.
set -uo pipefail

MAX_ATTEMPTS=4
RETRY_PATTERN='status code: 429|Too Many Requests|HTTP Status: 429|Unresolveable build extension|Could not transfer artifact|Could not transfer metadata|Failed to read artifact descriptor'
DELAYS=(30 60 90)
LOG="$(mktemp)"
trap 'rm -f "$LOG"' EXIT

attempt=0
while true; do
  attempt=$((attempt + 1))
  if [ "$attempt" -ge 2 ]; then
    mvn -U "$@" 2>&1 | tee "$LOG"
  else
    mvn "$@" 2>&1 | tee "$LOG"
  fi
  rc=${PIPESTATUS[0]}
  if [ "$rc" -eq 0 ]; then
    exit 0
  fi
  if [ "$attempt" -ge "$MAX_ATTEMPTS" ] || ! grep -Eqi "$RETRY_PATTERN" "$LOG"; then
    exit "$rc"
  fi
  delay=${DELAYS[$((attempt - 1))]}
  if [ -n "${MVN_RETRY_DELAY:-}" ]; then
    delay=$MVN_RETRY_DELAY
  fi
  echo "Maven failed (attempt $attempt/$MAX_ATTEMPTS) - retrying in ${delay}s with -U" >&2
  sleep "$delay"
done
