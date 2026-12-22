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

Add `pain` to your vcpkg manifest and include `<pain/pain.h>`. The SDK is available as a [local overlay port](https://github.com/paticcaa/pain#software-development-kit-sdk). The exported target supplies C++23, brpc, Protobuf and required link dependencies. The port installs the generated protocol headers.

```cmake
find_package(pain CONFIG REQUIRED)
target_link_libraries(client PRIVATE pain::pain)
```

`pain::pain` publicly links `pain::base`, so `pain_demo` can use logging and tracing by linking only `pain::pain`. Applications using just the base utilities can link `pain::base` directly. Both targets enable C++23 and AVX2. Run `./z.py test test_sdk` to verify the [standalone consumer](https://github.com/paticcaa/pain/tree/main/tests/sdk).

## Optional tracing

The SDK leaves the application's OpenTelemetry configuration untouched by default. If the application already manages a tracer provider and propagator, keep using them. To let Pain manage tracing, initialize once before creating spans or starting worker threads. Clean up after all requests, spans and workers have finished.

Include `<pain/base/tracer.h>` for `pain::init_tracer` and `pain::cleanup_tracer`. The example also uses `<pain/base/scope_exit.h>` and `<pain/base/plog.h>` to log and clean up on scope exit.

<!-- pain_demo:tracing -->

The OTLP HTTP endpoint defaults to `http://localhost:4318/v1/traces`. To change it, set `FLAGS_pain_base_tracer_otlp_http_exporter_url` before initialization. Skip both calls if tracing is unnecessary.

## Set the endpoint

On the `dev` page in Rinne, select the copy icon next to the address.

[![Copy the Yama endpoint 127.0.0.1:8201 under dev][address]][address]

[address]: ../../../images/rinne/en/address.png

On the manager, you can also find the endpoint at the end of the first line.

```bash
pctl cluster show dev
```

```output
dev   running   127.0.0.1:8201
```

Substitute your endpoint below. Use a new path in a ready pool. If you already ran the [quickstart](../../quickstart.md#create-and-reopen-a-stream), add `--pain_demo_create=false` to reopen the path.

```bash
build/debug+asan/bin/pain_demo \
  --pain_demo_filesystem=127.0.0.1:8201 \
  --pain_demo_pool=streams \
  --pain_demo_path=/db/t042/wal
```

```output
opened streams /db/t042/wal file_id=00000001000000010000050000000001
```

You can omit parent directories. The demo prints the 16-byte value returned by `FileStream::file_id()` as 32 hexadecimal digits. Reopening the same file preserves its ID. Deleting and recreating the path assigns a new one.

The demo operates on stream metadata only. The SDK reports `PAIN_ERR_UNIMPLEMENTED` through `pain::Controller` for `Append` and `Read`.

### Parse object IDs

Use `<pain/base/file_id.h>` for [`pain::FileID`](api.md#fileid) and `<pain/base/chunk_id.h>` for [`pain::ChunkID`](api.md#chunkid). Their `to_string()` methods produce strings of 32 and 48 hexadecimal digits respectively. `as_bytes()` returns a read-only view of the encoded bytes. Keep the ID alive and unchanged while using the view.

For external input, call `from_str(text, &id)` and check the returned `pain::Status` before using the result. Reserve `from_str_or_die(text)` for trusted constants. It returns the ID directly and terminates the process on invalid input.

## Code for opening a stream

The second argument to `Pool::open` is [OpenOptions](api.md#openoptions). Pass `{}` to read an existing stream or `{.mode = pain::OpenMode::kAppend}` to open it for appending. Use `kCreate` for a new path. If the path exists, creation returns `PAIN_ERR_ALREADY_EXISTS`.

Only `kCreate` accepts `redundancy` and `failure_domain`. Invalid options return `PAIN_ERR_INVALID_ARGUMENT`. Until placement is available, specifying either option with a valid value returns `PAIN_ERR_UNIMPLEMENTED` and leaves the path untouched. For now, set only `mode` when creating a stream.

The [example](https://github.com/paticcaa/pain/blob/main/src/examples/pain_demo/demo.cc) acquires a [FileSystem](api.md#filesystem), [Pool](api.md#pool) and [FileStream](api.md#filestream) in order. Each successfully returned pointer moves into a `std::unique_ptr` so earlier handles are released even if a later operation fails.

<!-- pain_demo:open-stream -->
