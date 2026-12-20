#!/usr/bin/env bash
# Run after ./z.py install core. Rinne imports the core, not the manager.
set -euo pipefail

cd "$(dirname "$0")/../output"
archive=pain-core-linux-x86_64.tar.gz
binaries=(yama asura oni sad)
for file in "${binaries[@]}"; do
    test -x "bin/$file"
    dynamic=$(readelf -d "bin/$file")
    if [[ "$dynamic" == *libasan.* ]]; then
        echo "$file depends on ASan. Run ./z.py install core before packaging." >&2
        exit 1
    fi
done
tar --mtime=@0 --owner=0 --group=0 --numeric-owner -czf "$archive" -C bin pain-core.json "${binaries[@]}"
sha256sum "$archive" | tee "$archive.sha256"
