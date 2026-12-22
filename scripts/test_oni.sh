#!/bin/bash
# Exercise a dedicated test replica. Both IDs must come from the caller.
set -eu

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/env.sh"
SAD=${SAD:-$SCRIPT_DIR/../build/debug+asan/bin/sad}
chunk_id=${1:?Usage: test_oni.sh CHUNK_ID ONI_ID}
oni_id=${2:?Usage: test_oni.sh CHUNK_ID ONI_ID}

oni_command() {
    local operation=$1
    shift
    "$SAD" --no-trace-export oni "$operation" --host "$PAIN_ONI_ADDRESS" --chunk-id "$chunk_id" "$@"
}

oni_command create-chunk --oni-id "$oni_id"
pending=()
for offset in 4 3 2 1 0; do
    oni_command append-chunk --data "$offset" --offset "$offset" &
    pending+=("$!")
done
for pid in "${pending[@]}"; do
    wait "$pid"
done

data=$(tr -dc A-Za-z0-9 </dev/urandom | head -c 4096)
oni_command append-chunk --offset 5 --data "$data"
oni_command read-chunk --offset 0 --length 4101
