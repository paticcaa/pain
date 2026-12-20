#!/bin/bash

# 计算当前脚本路径，使用绝对路径计算 env.sh
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"

source "$SCRIPT_DIR/env.sh" || exit 1
exec "${PAIN_DEMO:-$SCRIPT_DIR/../build/debug+asan/bin/pain_demo}" --pain_demo_filesystem "$PAIN_YAMA_ADDRESS" "$@"
