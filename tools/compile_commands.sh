#!/usr/bin/env bash
set -euo pipefail

cd "$(dirname "$0")/.."
./z.py config --hardware
ln -sfn build/debug+asan/compile_commands.json compile_commands.json
