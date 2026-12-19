#!/bin/bash

# 计算当前脚本路径，使用绝对路径计算 env.sh
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

source "$SCRIPT_DIR/env.sh" || exit 1
exec "$SCRIPT_DIR/../bazel-bin/src/examples/pain_demo/pain_demo" --pain_demo_filesystem "$PAIN_ASURA_ADDRESS" "$@"
