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

## Error handling

Branch on `status.error_code()` and log `status.error_str()` for diagnostics. Zero means success. Pain reserves 20000–29999 and defines constants such as `pain::PAIN_ERR_NOT_FOUND` in [errno.proto](https://github.com/paticcaa/pain/blob/main/protocols/pain/proto/errno.proto). RPC and system errors keep their original codes. Treat unknown nonzero codes as failures and retain the signed number and message.

| Situation | Action |
| --- | --- |
| Opening a pool returns `PAIN_ERR_NOT_FOUND` | Check the name and cluster. Call `create_pool` only if the application intends to create a pool. |
| A pool is still starting and returns `PAIN_ERR_UNAVAILABLE` | Try `open_pool` again later. |
| The 60-second wait for pool readiness expires with `PAIN_ERR_TIMEOUT` (20012) | Placement has succeeded. Check readiness later with `open_pool`. |
| One RPC times out, for example with `brpc::ERPCTIMEDOUT` (1008) | The operation may have taken effect. Check the result before repeating a write. |

When Asura rejects a request before execution because the leader changed, the SDK refreshes the route and retries a limited number of times. It returns other business errors directly. An application cannot infer that a retry is safe from `PAIN_ERR_STALE` alone. A pool replacement during the readiness wait also returns this code.

After a file call completes, check `pain::Controller::Failed()`. On failure, read `error_code()` and `ErrorText()`. Use the response and its attachment only on success. Before reusing the controller, call `Reset()` to clear the result and attachments and restore default settings.
