---
icon: box
description: Set up the C++ SDK and learn the call sequence.
---

# SDK overview

Pain provides a native C++ SDK. Connect to a cluster, select a pool, then create or open a stream by absolute path. Each pool has its own namespace.

## Prepare the client

The `pain-core-linux-x86_64.tar.gz` archive is for cluster deployment. To develop a C++ client, get the Pain source and follow the [C++ example](cpp/index.md) to build the SDK and demo.

Follow the [quickstart](../quickstart.md) for a local test environment. For an existing cluster, ask the operator for the Yama endpoint and pool name. The client must be able to reach the Asura addresses the cluster returns.

## Call sequence

1. Configure the connection to Yama with [FileSystem::create](cpp/api.md#filesystemcreate).
2. Use [open_pool](cpp/api.md#filesystemopen_pool) for an existing pool. For a new pool, call [create_pool](cpp/api.md#filesystemcreate_pool) or ask the operator to [create one with pctl](../pools.md).
3. Call [Pool::open](cpp/api.md#poolopen) to create or open a stream such as `/db/t042/wal`.
4. Release handles when finished. Managing handles with `std::unique_ptr` releases them on scope exit.

When a call returns [Status](cpp/api.md#status), check `status.ok()` before using output parameters. See the [C++ API reference](cpp/api.md) for signatures and parameter descriptions.
