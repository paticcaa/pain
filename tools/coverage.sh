#!/usr/bin/env bash
set -euo pipefail

build=$1
lcov --capture --directory "$build/src" --branch-coverage \
    --include "$PWD/src/*" --include "$PWD/include/*" \
    --exclude "$PWD/src/*/test/*" --exclude "$PWD/src/*/mock/*" \
    --output-file "$build/coverage.info"

# Exclude branches introduced by logging and assertions, preserving line counts.
# Adapted from https://github.com/baidu/babylon/blob/main/.github/workflows/filter_lcov.sh
grep -rnE 'PLOG_.*\(|BOOST_ASSERT' src/ include/ | cut -d: -f1,2 > "$build/ignore-branches"
awk -F: -v root="$PWD/" '
    NR == FNR { ignore[$1, $2] = 1; next }
    $1 == "SF" {
        file = index($2, root) == 1 ? substr($2, length(root) + 1) : $2
        removed = hits = 0
        print "SF:" file
        next
    }
    $1 == "BRDA" {
        split($2, branch, ",")
        if ((file, branch[1]) in ignore) {
            removed++
            if (branch[4] + 0 > 0) hits++
            next
        }
    }
    $1 == "BRF" { print "BRF:" $2 - removed; next }
    $1 == "BRH" { print "BRH:" $2 - hits; next }
    { print }
' "$build/ignore-branches" "$build/coverage.info" > "$build/coverage.lcov"
