---
icon: server
description: Manage clusters with Rinne or pctl.
---

# Deploy and manage Pain

Use pctl on Linux to manage one or more clusters. Rinne is the web console embedded in pctl. For a local deployment from the CLI, follow the [quickstart](quickstart.md).

## Start Rinne

After installing the [prerequisites](../../README.md#system-requirements), run the following from the repository root.

```bash
./z.py install
export PATH="$PWD/output/bin:$PATH"
pctl --json version
pctl web start --listen 127.0.0.1:8080
```

Open the printed URL. The loopback address keeps Rinne on this host. Set the service IP separately in the machine list. The management API has no login and can deploy executables, control processes and read logs. Only expose it to a trusted network.

1. Choose **Create cluster**. Enter a new name, mark the manager as local and choose the installed core or import a deployment package.
2. Select a template and review machines, ports and flags under **Yama**, **Asura** and **Oni**. On one host the default is one Yama, three Asura instances and one Oni.
3. Save the configuration and choose **Deploy and start**. The manager registers Asura and Oni with Yama, starts them and waits for heartbeats before initialization.
4. When the cluster is running, choose **Create pool**. Wait for all partitions to become ready. Give clients the **Endpoint** and pool name.

Use `pctl web status` to find the console and `pctl web stop` to stop it. Stopping Rinne leaves clusters running.

## Select a package

Use matching pctl and core packages (management API 6). Upgrade Yama, Asura, Oni, sad and SDK clients together. Older servers report errors in the response body. A new client checks only the RPC controller and can mistake an old server's failure for success.

The JSON output from `sad` provides the numeric code in `header.status` and diagnostics in `header.message`. When pctl forwards a core failure, `pctl --json` retains the original number in `error.status` and maps it to a management error category in `error.code`. See [SDK error handling](sdk/index.md#error-handling) for retry rules.

Run `./z.py install pctl` to build just the manager. Use `./z.py install core` followed by `scripts/package_core.sh` to package Yama, Asura, Oni, sad and `pain-core.json`. A [release workflow](../../.github/workflows/release.yml) attaches the Linux x86-64 package and its SHA-256 checksum to published releases.

Import archives only from trusted sources. The manager accepts local uploads, HTTP(S) URLs and absolute paths on SSH hosts. It checks the manifest, executables and management API, then deduplicates by SHA-256. The first deployment pins the binaries for that cluster. Reinstalling the default package leaves existing clusters on their pinned versions.

```bash
pctl --json package import --name pain-core.tar.gz < output/pain-core-linux-x86_64.tar.gz
pctl --json package list
```

## Deploy to multiple hosts

Start the console on the manager with a stable private IPv4 address reachable by the workers. Add one machine for each private address or hostname. Rinne resolves hostnames on the manager. Configure non-interactive SSH access from the manager to each remote machine and allow the required service ports between hosts.

The manager installs a pctl agent on each remote host and reuses it across deployments managed from the same address. Before approving an agent upgrade, check the affected hosts and stopped deployments. The agent keeps a backup of the previous binary and settings. Running core processes continue during the upgrade.

To add instances, first check the current topology. For example, to grow a local cluster from three Asura instances to four and one Oni to two, run the following.

```bash
pctl cluster show dev
pctl cluster scale dev --asuras 4 --onis 2
pctl --json cluster show dev
```

Counts are totals. Confirm the new heartbeats and check that the cluster ID is unchanged. Existing partitions stay where they are. New pools can use the added instances.

## Inspect a deployment

```bash
pctl --json cluster show dev
pctl --json pool show streams --cluster dev
pctl --json cluster events dev
pctl instance logs asura-1 --cluster dev --tail 80
pctl instance logs asura-1 --cluster dev --source stdout
pctl --json instance flags asura-1 --cluster dev
```

Start with the deployment steps, initialization state and member heartbeats. For a pool that is still waiting, compare each partition’s peers, active peers and leader. See [Manage pools](pools.md) for troubleshooting steps.

## Data and recovery

pctl uses `~/deployment/pain` by default. Set `PCTL_HOME` before starting the console or pass `--home` to the CLI to choose another directory. Keep the setting consistent across commands.

**Keep the original Yama catalog.** Yama persists the cluster number, member IDs, initialization state, pool plans and allocation counters in its instance's `data/` directory. A restart changes the heartbeat session. Wait for new heartbeats and Raft leaders before accessing the pools. If the catalog is missing, restore it along with the corresponding Asura state. A stand-alone Yama needs `--pain_yama_cluster_id` on every start and `--pain_yama_create_if_missing` only on first deployment.

pctl reserves a positive 32-bit cluster number in `PCTL_HOME/cluster-sequence.json` when it creates or copies a cluster. Keep the sequence file even after deleting a cluster. Separate managers have independent number spaces. Coordinate numbers across deployments that need to recognize each other's IDs. Schema 3 configurations and the new wire and disk formats require a coordinated upgrade. The current release has no in-place migration from UUID-based metadata.

Oni's default `memory://` store loses data on shutdown. With `local://data`, it validates each record's ID and owner and reopens existing replicas as sealed. A repeated create for the same ID and server preserves the payload. Deleting a cluster removes its configuration, binaries, logs and data.

See the [detailed Chinese operations guide](../cn/deployment.md) for agent recovery, monitoring and the full command reference.
