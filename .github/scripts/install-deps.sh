#!/usr/bin/env bash
set -euo pipefail

sudo apt-get update
sudo apt-get install -y --no-install-recommends \
    build-essential gcc-13 g++-13 git curl zip unzip tar cmake ninja-build pkg-config \
    autoconf autoconf-archive automake libtool libltdl-dev flex bison nasm yasm \
    python3 python3-venv python3-pip libelf-dev clang-format-16 lcov
sudo ln -sf /usr/bin/clang-format-16 /usr/bin/clang-format
