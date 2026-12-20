---
icon: edit
description: Connect to a cluster and open a stream by path.
---

# C++ example

Use `pain_demo` to connect to an existing pool and open a stream by path. For a fresh cluster, start with the [quickstart](../../quickstart.md).

## Build the native SDK

Install the [prerequisites](https://github.com/paticcaa/pain#system-requirements) and run the following from the repository root.

```bash
./z.py build pain pain_demo
```

Inside the same Bazel workspace, depend on `//src/pain:pain_core` and include `<pain/pain.h>`. See the [example target](https://github.com/paticcaa/pain/blob/main/src/examples/pain_demo/BUILD). Public interfaces depend on generated Protobuf headers and brpc types. Copying the `include/pain` directory alone is insufficient.

## Set the endpoint

On the manager, read `data.endpoint` from `pctl --json cluster show dev` or copy the endpoint from the Rinne cluster view. Substitute that address below. Use a new path in a ready pool.

```bash
bazel-bin/src/examples/pain_demo/pain_demo \
  --pain_demo_filesystem=127.0.0.1:8201 \
  --pain_demo_pool=streams \
  --pain_demo_path=/db/t042/wal
```

To open the same path again, add `--pain_demo_create=false`. You can omit parent directories.

## Code for opening a stream

The [example](https://github.com/paticcaa/pain/blob/main/src/examples/pain_demo/demo.cc) acquires a [FileSystem](api.md#filesystem), [Pool](api.md#pool) and [FileStream](api.md#filestream) in order. Each successfully returned pointer moves into a `std::unique_ptr` so earlier handles are released even if a later operation fails.

<!-- pain_demo -->
