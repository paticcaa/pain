#!/bin/bash

# This script is used to test the Oni program

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
source "$SCRIPT_DIR/env.sh" || exit 1

SAD=${SAD:-$SCRIPT_DIR/../build/debug+asan/bin/sad}

chunk_id=$($SAD oni create-chunk --host $PAIN_ONI_ADDRESS | jq .chunk_id | tr -d '"')
echo "chunk id: $chunk_id"

if [ -z $chunk_id ]; then
    echo "Failed to create chunk"
    exit 1
fi


$SAD oni append-chunk -c $chunk_id -d 4 -o 4 --host $PAIN_ONI_ADDRESS &
$SAD oni append-chunk -c $chunk_id -d 3 -o 3 --host $PAIN_ONI_ADDRESS &
$SAD oni append-chunk -c $chunk_id -d 2 -o 2 --host $PAIN_ONI_ADDRESS &
$SAD oni append-chunk -c $chunk_id -d 1 -o 1 --host $PAIN_ONI_ADDRESS &
$SAD oni append-chunk -c $chunk_id -d 0 -o 0 --host $PAIN_ONI_ADDRESS

data=$(tr -dc A-Za-z0-9 </dev/urandom | head -c 4096)
$SAD oni append-chunk -c $chunk_id --offset 5 --data $data --host $PAIN_ONI_ADDRESS

$SAD oni read-chunk -c $chunk_id --offset 0 --length 4101 --host $PAIN_ONI_ADDRESS
