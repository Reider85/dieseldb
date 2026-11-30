#!/usr/bin/env bash
# Retry Maven only on Maven Central transport failures (HTTP 429 and build
# extension resolution). Real compilation/test failures are returned as-is.
#
# CI uses .mvn/ci-settings.xml (Google's Maven Central mirror) because GitHub
# runner IPs are rate-limited by repo.maven.apache.org; the mirror removes the
# 429 that a cold plugin resolution can otherwise hit for the entire backoff
# window. The -s flag is added only when that file exists, so local dev runs
# keep using their own ~/.m2/settings.xml.
set -uo pipefail

MAX_ATTEMPTS="${MVN_RETRY_ATTEMPTS:-5}"
RETRY_PATTERN='status code: 429|Too Many Requests|HTTP Status: 429|Unresolveable build extension|Could not transfer artifact|Could not transfer metadata|Failed to read artifact descriptor|Connection reset|Connection timed out|Read timed out'
DELAYS=(30 60 120 180)
LOG="$(mktemp)"
trap 'rm -f "$LOG"' EXIT

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CI_SETTINGS="$SCRIPT_DIR/../.mvn/ci-settings.xml"

attempt=0
while true; do
  attempt=$((attempt + 1))
  cmd=(mvn)
  if [ "$attempt" -ge 2 ]; then
    cmd+=(-U)
  fi
  if [ -f "$CI_SETTINGS" ]; then
    cmd+=(-s "$CI_SETTINGS")
  fi
  cmd+=("$@")
  "${cmd[@]}" 2>&1 | tee "$LOG"
  rc=${PIPESTATUS[0]}
  if [ "$rc" -eq 0 ]; then
    exit 0
  fi
  if [ "$attempt" -ge "$MAX_ATTEMPTS" ] || ! grep -Eqi "$RETRY_PATTERN" "$LOG"; then
    exit "$rc"
  fi
  idx=$((attempt - 1))
  if [ "$idx" -ge "${#DELAYS[@]}" ]; then
    idx=$((${#DELAYS[@]} - 1))
  fi
  delay=${DELAYS[$idx]}
  if [ -n "${MVN_RETRY_DELAY:-}" ]; then
    delay=$MVN_RETRY_DELAY
  fi
  jitter=$((RANDOM % 15))
  delay=$((delay + jitter))
  echo "Maven failed (attempt $attempt/$MAX_ATTEMPTS) - retrying in ${delay}s with -U" >&2
  sleep "$delay"
done
