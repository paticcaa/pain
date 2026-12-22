---
icon: play
description: Start a local cluster and create your first stream.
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

The install step builds optimized management and core binaries. The demo builds separately against the SDK in your checkout. If you already have a cluster, go to the [C++ example](sdk/cpp/index.md).

## Deploy a cluster

Binding to loopback keeps the services on this machine. If `dev` already exists, use a new name in every command.

```bash
pctl cluster create dev --machine 127.0.0.1
pctl cluster deploy dev
pctl --json cluster show dev
```

The first command saves the configuration. Deployment starts one Yama, three Asura instances and one Oni. Check that `data.state` is `running` and `data.initialized` is `true`. Note the Yama address in `data.endpoint`. The cluster starts with no pools.

## Create a pool

```bash
pctl pool create streams --cluster dev
pctl --json pool show streams --cluster dev
```

Wait for `data.ready` to become `true`. If the pool stays pending, follow the steps in [Manage pools](pools.md).

## Create and reopen a stream

```bash
PCTL_CLUSTER=dev bash scripts/test_pain_demo.sh --pain_demo_pool streams --pain_demo_path /db/t042/wal
PCTL_CLUSTER=dev bash scripts/test_pain_demo.sh --pain_demo_pool streams --pain_demo_path /db/t042/wal --pain_demo_create=false
```

Look for `opened streams /db/t042/wal` both times. The first command requires a new path. The second opens that path read-only.

## Stop the test cluster

Yama restores pool routes from disk on restart. The default Oni store loses its in-memory data on shutdown. Deleting this test cluster removes its data and configuration.

```bash
pctl cluster stop dev --confirm dev
```

See [deployment](deployment.md) to inspect logs, add machines or manage a cluster from Rinne.
