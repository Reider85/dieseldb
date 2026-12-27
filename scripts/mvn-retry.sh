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
# Transient transport failures only. "Could not transfer metadata" is
# deliberately absent: the nightly build emits it as a harmless WARNING for
# the retired jvnet-nexus-releases repo (PKIX cert failure) on every run, and
# retrying that WARN turned any real test failure into 5 full suite runs and a
# 30-min job timeout.
# dependency-check data-source updates (NVD API, KEV, hosted suppressions,
# RetireJS) are network fetches that can fail transiently (e.g. HTTP 503
# "Backend.max_conn reached" from raw.githubusercontent.com). Retry the whole
# Maven invocation in that case; a real analysis/vulnerability failure does not
# match these markers.
RETRY_PATTERN='status code: 429|Too Many Requests|HTTP Status: 429|Unresolveable build extension|Could not transfer artifact|Failed to read artifact descriptor|Connection reset|Connection timed out|Read timed out|Backend\.max_conn reached|Unable to continue dependency-check analysis|Failed to initialize the RetireJS repo'
# Deterministic failures must never be retried: retrying a 7-min network test
# run 5x is exactly what pushed profile-stability past its 30-min cap. A real
# red build should surface once, fast.
NON_RETRYABLE_PATTERN='There are test failures|COMPILATION ERROR|invalid target release|Tests run: [0-9]+, Failures: [1-9]|Tests run: [0-9]+, Failures: [0-9]+, Errors: [1-9]'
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
  if [ "$attempt" -ge "$MAX_ATTEMPTS" ] \
      || grep -Eqi "$NON_RETRYABLE_PATTERN" "$LOG" \
      || ! grep -Eqi "$RETRY_PATTERN" "$LOG"; then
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
