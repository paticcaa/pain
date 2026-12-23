---
illustration: quickstart.svg
description: Start a local cluster and create a stream.
---

# Quickstart

Start a local cluster with pctl, then create and reopen a stream with the C++ SDK.

<div class="flow" markdown="1">

1. [**Deploy a cluster** `dev`](#deploy-a-cluster)
2. [**Create a pool** `streams`](#create-a-pool)
3. [**Open a stream** `/db/t042/wal`](#create-and-reopen-a-stream)

</div>

## Prepare the host

Use an x86-64 Linux host with AVX2 and the [build dependencies](../../README.md#system-requirements). Run these commands from the repository root in the same shell. The first build needs network access to fetch dependencies and toolchains.

```bash
./z.py install
./z.py build pain_demo
export PATH="$PWD/output/bin:$PATH"
pctl version
```

```output
  "core": {
    "management_api": 7,
    "version": "0.2.0"
  },
  "core_error": null,
```

Continue when `core_error` is `null`. These excerpts come from a local run. Versions, ports and file IDs can vary. For a browser walkthrough, see [Deploy with Rinne](deployment.md#start-rinne).

## Deploy a cluster

Bind the services to loopback. If `dev` already exists, use a different name throughout.

```bash
pctl cluster create dev --machine 127.0.0.1
pctl cluster deploy dev
```

```output
dev   draft   127.0.0.1:8201
dev   running   127.0.0.1:8201
Cluster 1   initialized=true   pools=0
```

`draft` means pctl saved the configuration. Once you see `running` and `initialized=true`, note the endpoint. This run used `127.0.0.1:8201`.

```bash
pctl cluster list
```

```output-table
CLUSTER                  STATE          RUNNING      YAMA
dev                      running        5/5          127.0.0.1:8201
```

`5/5` means all five processes are running, with one Yama, three Asura instances and one Oni.

## Create a pool

```bash
pctl pool create streams --cluster dev
```

```output
streams   1   ready=true   partitions=12   replicas=3
```

Wait for `ready=true` before opening a stream. If creation times out, [check the pool and its partitions](pools.md#check-readiness).

<details markdown="1">
<summary>Compare the same run in Rinne</summary>

Open the existing `dev` cluster in [Rinne](deployment.md#start-rinne). Look for five running processes and a **Ready** badge on `streams`.

[![The running dev cluster with five processes and the ready streams pool with 12 partitions and three replicas each][ready]][ready]

[ready]: ../images/rinne/en/ready.png

</details>

## Create and reopen a stream

Create a new path. If the path already exists, skip to the read-only command below.

```bash
PCTL_CLUSTER=dev \
  bash scripts/test_pain_demo.sh \
  --pain_demo_pool=streams \
  --pain_demo_path=/db/t042/wal
```

```output
PAIN_YAMA_ADDRESS: 127.0.0.1:8201
PAIN_ONI_ADDRESS: 127.0.0.1:8101
opened streams /db/t042/wal file_id=00000001000000010000050000000001
```

Add `--pain_demo_create=false` to reopen the path read-only.

```bash
PCTL_CLUSTER=dev \
  bash scripts/test_pain_demo.sh \
  --pain_demo_pool=streams \
  --pain_demo_path=/db/t042/wal \
  --pain_demo_create=false
```

```output
opened streams /db/t042/wal file_id=00000001000000010000050000000001
```

Compare the two `opened` lines. Matching `file_id` values confirm you opened the same stream. See the [C++ example](sdk/cpp/index.md) for the code.

## Stop the test cluster

**The default Oni store loses its in-memory data on shutdown.** Leave the cluster running to keep experimenting. Yama restores pool routes from disk on restart.

```bash
pctl cluster stop dev --confirm dev
```

```output
dev   stopped   127.0.0.1:8201
```
