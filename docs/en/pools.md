---
icon: cluster
description: Create a pool, check its status and get the endpoint.
---

# Manage pools

Each pool has its own namespace. The same path in two pools refers to two different streams.

![In the dev cluster, the streams and archive pools each have a stream named /db/t042/wal.](../images/pool-paths.svg)

## Choose or create a pool

Deploy `dev` with [Rinne](deployment.md#start-rinne) or the [CLI](quickstart.md#deploy-a-cluster). If `streams` already exists, [check readiness](#check-readiness).

### Create in Rinne

Open **Pools** in `dev` and select **Create pool**. Enter `streams` and keep three replicas per partition. Check the preview for **12 partitions · 36 replicas**, then select **Create pool**.

The dialog closes immediately and the list shows `streams` as **Creating**. Once partition data arrives, the list shows how many partitions have elected a leader. The status changes to **Ready** when all partitions are ready. If the request fails, review the error in the list and select **Edit and retry** to reopen your settings.

[![Create streams on dev with three online Asura instances and three replicas per partition][pool]][pool]

[pool]: ../images/rinne/en/pool.png

### Create from the CLI

```bash
pctl pool create streams --cluster dev
```

```output
streams   1   ready=true   partitions=12   replicas=3
```

The defaults require three online Asura instances. With only one Asura, use `pctl pool create scratch --cluster dev --replicas 1` for testing. A single replica cannot tolerate an instance failure.

## Check readiness

Look for **Ready** on the `streams` row. Clients can now connect. Select **View partitions** and check for one leader per partition.

[![The streams row shows Ready with View partitions on the right][pools]][pools]

[pools]: ../images/rinne/en/pools.png

<details markdown="1">
<summary>See the replicas and leaders for all 12 partitions</summary>

[![The partition window shows three replicas and one marked leader for each of the 12 partitions][partitions]][partitions]

[partitions]: ../images/rinne/en/partitions.png

</details>

Run `pool show` in a terminal. In this run, the first partition had three active replicas and its leader was `127.0.0.1:8001`. Leaders can change after an election.

```bash
pctl pool show streams --cluster dev
```

```output-table
streams   1   ready=true   partitions=12   replicas=3
ID       RANGE                    LEADER                  ACTIVE   PEERS
1 [−∞, /3)                 127.0.0.1:8001          3        ["127.0.0.1:8001","127.0.0.1:8002","127.0.0.1:8003"]
```

<details markdown="1">
<summary>If creation times out or the pool stays pending</summary>

1. Check `pctl pool list --cluster dev` first. Repeating creation with the same name and configuration reuses the pool. Changing the replica count or split keys for that name causes a conflict.
2. Run `pctl cluster show dev` to check Asura processes and heartbeats. The Yama leader must be able to probe each Asura and send it missing replicas. In `pctl --json pool show streams --cluster dev`, compare `peers` with `active_peers` in `data.partitions` and look for missing `leader` values.
3. Inspect logs for the affected instance, for example with `pctl instance logs asura-1 --cluster dev --tail 80`. After recovery, check again for `data.ready` to become `true`.

</details>

## Connect a client

Select the copy icon beside the address under `dev`. This example passes the Yama endpoint `127.0.0.1:8201` and pool name `streams` to the SDK.

[![The copy icon next to the Yama endpoint 127.0.0.1:8201 under dev][address]][address]

[address]: ../images/rinne/en/address.png

Scripts can read `data.endpoint` from `pctl --json cluster show dev`. Clients must also reach all Asura addresses. A loopback endpoint works only for local clients.

Use the [C++ example](sdk/cpp/index.md) to open an existing pool. Applications can also create a pool with [FileSystem::create_pool](sdk/cpp/api.md#filesystemcreate_pool).

**Pool identity survives a restart.** The pool number is unique within its cluster. Partition numbers start at 1 in each pool. Use the cluster, pool and partition numbers together when inspecting a Raft group. After a Yama restart, wait for fresh heartbeats and leaders. If the catalog is missing, restore the original data directory. See the [deployment guide](deployment.md).
