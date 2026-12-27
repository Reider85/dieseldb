#!/bin/sh
# check-flaky-jsonl-compat.sh - verify the flaky-jsonl profile runs ONLY
# the quarantined JSONL 1M-row benchmark (JsonlStorageAdvancedTest).
#
# Usage: ./scripts/check-flaky-jsonl-compat.sh
#
# Why this exists: profile `flaky-jsonl` sets diesel.storage.type=jsonl and
# runs @Tag("flaky") tests. It must select ONLY JsonlStorageAdvancedTest's
# 1M-row benchmark; every other @Tag("flaky") class has its own dedicated
# step via profile 'flaky'. Running engine-level flaky tests in the same
# reused JVM as the 1M benchmark caused cross-test contamination and nightly
# reds (WALReadAllIsAlreadySortedTest on windows-2022-23-ea, 2026-12-24/25).
# This script fails when:
#   1. a path in the flaky-jsonl <exclude> list no longer exists (stale), or
#   2. a @Tag("flaky") class other than JsonlStorageAdvancedTest is missing
#      from the exclude list (it would silently run in the JSONL step again).

set -u

repo_root=$(cd "$(dirname "$0")/.." && pwd)
test_dir="$repo_root/src/test/java"
benchmark_class="diesel/JsonlStorageAdvancedTest.java"

# Step 1: enumerate every @Tag("flaky") class.
flaky_classes=$(
    grep -rlE '@Tag\(\s*"flaky"\s*\)' "$test_dir" --include='*.java' 2>/dev/null \
        | sed "s|^$test_dir/||" \
        | sort -u
)

if [ -z "$flaky_classes" ]; then
    echo "WARN: no @Tag(\"flaky\") classes found - did the test layout change?"
    exit 0
fi

# Step 2: extract the <exclude> paths from the flaky-jsonl profile in pom.xml.
excluded_paths=$(
    awk '
        /<id>flaky-jsonl<\/id>/ { in_profile = 1 }
        in_profile && /<\/profile>/ { in_profile = 0 }
        in_profile && /<exclude>/ {
            match($0, /<exclude>([^<]+)<\/exclude>/, m)
            print m[1]
        }
    ' "$repo_root/pom.xml" \
        | sort -u
)

# Step 3: stale excludes.
stale_excludes=""
for excl in $excluded_paths; do
    if [ ! -f "$test_dir/$excl" ]; then
        stale_excludes="$stale_excludes $excl"
    fi
done

if [ -n "$stale_excludes" ]; then
    echo "ERROR: flaky-jsonl profile excludes non-existent test file(s):" >&2
    for excl in $stale_excludes; do
        echo "  $excl" >&2
    done
    echo "Update pom.xml <profile><id>flaky-jsonl</id> to remove the stale <exclude>." >&2
    exit 1
fi

# Step 4: every @Tag("flaky") class except the JSONL benchmark itself must be
# excluded, otherwise it runs in the flaky-jsonl step in a shared reused JVM.
missing_excludes=""
for cls_path in $flaky_classes; do
    if [ "$cls_path" = "$benchmark_class" ]; then
        continue
    fi
    if ! printf '%s\n' "$excluded_paths" | grep -qxF "$cls_path"; then
        missing_excludes="$missing_excludes $cls_path"
    fi
done

if [ -n "$missing_excludes" ]; then
    echo "ERROR: @Tag(\"flaky\") class(es) missing from flaky-jsonl <exclude> list:" >&2
    for cls_path in $missing_excludes; do
        echo "  $cls_path" >&2
    done
    echo "Only $benchmark_class may run in the flaky-jsonl profile." >&2
    echo "Add the missing path(s) to the flaky-jsonl <excludes> block in pom.xml." >&2
    exit 1
fi

echo "Verified: flaky-jsonl runs only $benchmark_class ($excluded_paths excluded)."
exit 0
