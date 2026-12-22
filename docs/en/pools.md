---
icon: cluster
description: Create a pool, check its status and get the endpoint.
---

# Manage pools

Each pool has its own namespace. The same path in two pools refers to two different streams.

![In the dev cluster, the streams and archive pools each have a stream named /db/t042/wal.](../images/pool-paths.svg)

## Choose or create a pool

Start a cluster with the [quickstart](quickstart.md). These commands use the cluster named `dev`. If a suitable pool already exists, skip creation and check its status.

```bash
pctl --json cluster show dev
pctl --json pool list --cluster dev
```

Check that `data.initialized` is `true`. A new cluster starts with an empty pool list. On the cluster page in Rinne, select **Create pool** and enter `streams`. You can also use the CLI.

```bash
pctl pool create streams --cluster dev
pctl --json pool show streams --cluster dev
```

The defaults require at least three online Asura instances. For a test cluster with one Asura, use `pctl pool create scratch --cluster dev --replicas 1`. A single replica cannot tolerate an instance failure.

## Check readiness

Wait for **Ready** in Rinne or `data.ready` to be `true` in the output of `pool show`. After a timeout, query the existing pool first. Repeating creation with the same name and configuration reuses the pool. Changing replica count or split keys for that name causes a conflict.

If the pool stays pending, check the following.

1. Run `pctl cluster show dev` and confirm the Asura instances are running and sending heartbeats.
2. In Rinne, select **View partitions** or inspect `data.partitions`. Compare `peers` with `active_peers` for each entry and check that `leader` is present.
3. Inspect logs for any missing instances, for example with `pctl instance logs asura-1 --cluster dev --tail 80`. After recovery, check the pool again.

## Connect a client

Copy **Endpoint** from Rinne or read `data.endpoint` in `pctl --json cluster show dev`. Give the client this endpoint and the pool name. The client must also be able to reach the Asura addresses. A loopback endpoint works only for local clients.

Use the [C++ example](sdk/cpp/index.md) to open an existing pool. Applications can also create a pool with [FileSystem::create_pool](sdk/cpp/api.md#filesystemcreate_pool).

**Pool identity survives a restart.** The pool number is unique within its cluster. Partition numbers start at 1 in each pool. Use the cluster, pool and partition numbers together when inspecting a Raft group. After a Yama restart, wait for fresh heartbeats and leaders. If the catalog is missing, restore the original data directory. See the [deployment guide](deployment.md).
