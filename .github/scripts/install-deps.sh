#!/usr/bin/env bash
set -eu

sudo apt-get update
sudo apt-get install -y \
    p7zip clang-format-16 ccache clang-tidy libcunit1-dev libaio-dev libssl-dev libjson-c-dev \
    libcmocka-dev uuid-dev libiscsi-dev liblz4-dev libkeyutils-dev libncurses5-dev libncursesw5-dev \
    python3 python3-pip python3-dev unzip libfuse3-dev patchelf libibverbs-dev librdmacm-dev \
    libelf-dev libnuma-dev python3-pyelftools meson nasm autoconf automake libtool pkg-config
sudo ln -sf /usr/bin/clang-format-16 /usr/bin/clang-format
