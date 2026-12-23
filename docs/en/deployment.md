---
illustration: deployment.svg
description: Deploy and scale with Rinne or pctl.
---

# Deploy and manage Pain

Use Rinne, the web console built into pctl, to manage Linux clusters. The diagram shows the default single-host setup. For a local CLI deployment, follow the [quickstart](quickstart.md).

![One Yama, three Asura instances and one Oni on a single host. Asura and Oni send heartbeats to Yama.](../images/cluster-topology.svg)

## Start Rinne

Install the [prerequisites](../../README.md#system-requirements), then start the console from the repository root.

```bash
./z.py install
export PATH="$PWD/output/bin:$PATH"
pctl web start --listen 127.0.0.1:8080
```

```output
Pain Console  http://127.0.0.1:8080
```

Open the printed URL on this host. **Rinne has no login.** Anyone with access can deploy executables, control processes and read logs. Only expose it to a trusted network. Select any screenshot below to see it at full size.

### 1. Add the local machine

Select **Create cluster** and name it `dev`. Choose **Local**, enter `127.0.0.1` and keep the default package. Select **Prepare and continue**. The role editor opens once the local pctl daemon is ready.

[![The dev cluster with one local machine at 127.0.0.1 in Rinne][machine]][machine]

[machine]: ../images/rinne/en/machine.png

### 2. Check the roles

Keep the balanced template with one Yama, three Asura instances and one Oni. Leave ports blank for automatic assignment. Select **Save configuration**.

[![Asura selected with three instances and automatic ports on the local machine][roles]][roles]

[roles]: ../images/rinne/en/roles.png

### 3. Deploy and start

When `dev` shows **Draft**, select **Deploy and start**. Deployment continues even if you close the browser.

[![Draft cluster dev with Deploy and start on the right][draft-head]][draft-head]

[draft-head]: ../images/rinne/en/draft-head.png

Wait for all five processes to show **Running**. Select an instance name to view its logs and startup arguments. For Asura and Oni, the details also show membership and the last heartbeat time. The process table marks members that go offline.

[![Five running processes in dev with a Create pool button below the table][running]][running]

[running]: ../images/rinne/en/running.png

### 4. Create the first pool

Below the process table, select **Create pool**. [Enter the name](pools.md#create-in-rinne) `streams` and keep three replicas per partition. Once the pool is **Ready**, select **View partitions**, then [copy the endpoint](pools.md#connect-a-client).

[![The ready streams pool with 12 partitions, three replicas per partition and View partitions on the right][pools]][pools]

[pools]: ../images/rinne/en/pools.png

Use `pctl web status` to find the console and `pctl web stop` to stop it. Stopping Rinne leaves both the daemon and clusters running. The service IP in the machine list is independent of the console address.

## Select a package

Use matching pctl and core packages (management API 7). Upgrade Yama, Asura, Oni, sad and SDK clients together. Older servers report errors in the response body. A new client checks only the RPC controller and can mistake an old server's failure for success.

Both `sad` and `pctl --json` use `asura` and `oni` in `node.role`. These values match the executable names and the `--role` choices for `sad yama register-node`. Pass the Yama endpoint to Asura and Oni with `--pain_common_cluster_yama_address`.

The JSON output from `sad` provides the numeric code in `header.status` and diagnostics in `header.message`. When pctl forwards a core failure, `pctl --json` retains the original number in `error.status` and maps it to a management error category in `error.code`. See [SDK error handling](sdk/index.md#error-handling) for retry rules.

Building pctl or Rinne from source requires Node.js and npm. Use Node.js 20 or later. The first build installs the locked frontend dependencies automatically. The manager embeds the console, so deployed hosts do not need Node.js.

Run `./z.py install pctl` to build just the manager. Use `./z.py install core` followed by `scripts/package_core.sh` to package Yama, Asura, Oni, sad and `pain-core.json`. A [release workflow](../../.github/workflows/release.yml) attaches the Linux x86-64 package and its SHA-256 checksum to published releases.

Import archives only from trusted sources. The manager accepts local uploads, HTTP(S) URLs and absolute paths on SSH hosts. It checks the manifest, executables and management API, then deduplicates by SHA-256. The first deployment pins the binaries for that cluster. Reinstalling the default package leaves existing clusters on their pinned versions.

```bash
pctl --json package import --name pain-core.tar.gz < output/pain-core-linux-x86_64.tar.gz
pctl --json package list
```

## Deploy to multiple hosts

Preparing machines starts or reuses the manager daemon. Deployment, startup and expansion check it again. It listens on a free loopback port by default and serves health checks. The CLI works without Web. You can control the daemon independently.

```bash
pctl daemon start
pctl --json daemon status
pctl daemon stop
```

The first manager daemon start, including one triggered by machine preparation, creates `PCTL_HOME/catalog-id.json`. Keep it with the cluster configuration. The running daemon reports `role`, `manager_id`, `pid`, `url` and `healthy`. The ID identifies the management directory even when the console address changes.

Enter private IPv4 addresses or hostnames. **Prepare and continue** resolves hostnames on the manager and checks every machine, including those without assigned roles. All machines must be ready before you can assign roles. Fix the issue shown on each failed row and select **Retry failed machines**. Going back preserves the results. Canceling the wizard leaves the daemons running for reuse.

**Behavior change.** Creating, editing or copying a draft now prepares all target machines and may install or start remote agents over SSH. To check machines independently, repeat `--machine` for each local host or remote `host:port`. This requires no core package, allocates no cluster number and starts no Yama, Asura or Oni processes.

```bash
pctl --json machine prepare --machine 10.0.0.11 --machine 10.0.0.12:8080
```

The manager validates the list before contacting workers. Results appear in input order under `data.machines`. On partial failure, the command exits with a nonzero status. Check `ready` and `error` in `error.machines` and retry just the failed addresses. Each successful preparation records the fixed IPv4 address, agent port and time in `PCTL_HOME/machines/<IPv4>/prepared.json`. Reuse the same mode and port for that address.

Allow non-interactive SSH from the manager to each remote IP and open the required ports on a trusted network. The manager reuses healthy agents with the same owner and build. If a connection is refused, it checks `~/deployment/pain/agents/<IPv4>:<port>/` on the remote machine, then installs or restarts the agent as needed. It refuses to replace other services and agents belonging to another manager. An agent serves health checks and node operations only. The endpoints have no authentication.

To start an agent manually, read `data.manager_id` from `pctl --json daemon start` on the manager. Set `MANAGER_ID` to that value in a separate working directory on the remote host.

```bash
pctl --home "$PWD" daemon start --listen 10.0.0.12:8080 --manager-id "$MANAGER_ID"
pctl --home "$PWD" --json daemon status
```

The agent stores its owner and address in `daemon/settings.json`. Stopping the agent leaves core processes running but their remote status becomes unknown. Restart it with the same home. Before approving an upgrade, check the manager ID, affected machines and builds. For `confirmation_required` with `error.impact.kind` set to `upgrade_agents`, review `error.impact.agents` and repeat the same command with `--confirm <error.confirm>`. A change in operation or inventory requires fresh approval. Each upgraded agent backs up its executable and settings. The `backup` field in the machine preparation result gives the directory. Deployment directories stay in place and their ports remain reserved.

## Scale out a local cluster

Start with the initialized `dev` cluster and check that all five processes are running.

```bash
pctl cluster list
```

```output-table
CLUSTER                  STATE          RUNNING      YAMA
dev                      running        5/5          127.0.0.1:8201
```

Select **Scale out** on the process tab. Keep the local machine and select **Prepare and continue**. On both the Asura and Oni tabs, select the machine and set **Add** to `1`. Check the totals and select **Add and start**.

[![Add one Asura and one Oni to dev for a total of one Yama, four Asura instances and two Oni instances][scale]][scale]

[scale]: ../images/rinne/en/scale.png

For the same change from the CLI, pass the **new totals** to `--asuras` and `--onis`. Look for `7/7` when the new processes are running.

```bash
pctl cluster scale dev --asuras 4 --onis 2
pctl cluster list
```

```output-table
CLUSTER                  STATE          RUNNING      YAMA
dev                      running        7/7          127.0.0.1:8201
```

Use `pctl --json cluster show dev` to check the new heartbeats and confirm the cluster ID is unchanged. Existing partitions stay where they are. New pools can use the added instances.

## Register an Oni instance and add disks

Register an external Oni instance with optional initial disk numbers. Set `oni_id` to the returned `data.node.id` and start Oni before running `add-disk`. For an existing Oni instance, look up its ID with `cluster show` and skip the first command.

```bash
pctl --json add-oni 10.0.0.11:8101 --cluster dev --host host01 --rack rack01 --region east --zone a --disks 0,2,5
```

```bash
pctl --json add-disk --cluster dev --oni "$oni_id" --index 0,2,5
```

Wait for the next heartbeat. Here is the result for the local managed Oni (`oni_id=1`). The `registered` and `reported` lists should match.

```bash
pctl cluster show dev
```

```output
Oni 1   127.0.0.1:8101   registered=[0,2,5]   reported=[0,2,5]
```

`--host` identifies a machine within the cluster. `--rack`, `--region` and `--zone` (availability zone) are optional. Omitted labels are unknown. All Oni processes on the same host must agree on its location. Inspect the `node` fields for each Oni instance in `pctl --json cluster show dev`. Placement does not use these labels yet.

Pass the numeric ID from `node.id` to `pctl add-disk --oni` and to `sad` commands that take `--oni-id`. The instance name `oni-1` is used for process management. Check `chunk_options.oni_id` in the output of `sad oni query-chunk` to confirm which Oni owns a replica.

Disk numbers range from 0 to 65535 within each Oni instance. Duplicates are harmless. An invalid number rejects the batch. pctl first registers the numbers on Yama and then calls Oni if online. The response contains Yama's `node.disks` and Oni's `local_disks` (null if offline).

Oni currently tracks numbers in memory. Retry `add-disk` after restarting it. No device is opened or formatted. Yama keeps the registered numbers across restarts. It returns `PAIN_ERR_NOT_FOUND` for unregistered disks while accepting known disks in the same heartbeat. Check `registered` and `reported` with `cluster show`.

## Inspect a deployment

In **Events**, filter by **Success**. The newest events appear first. Look for the creation of `streams` just above the completed deployment of `dev`.

[![Successful events from creating the cluster configuration through startup, initialization and pool creation][events]][events]

[events]: ../images/rinne/en/events.png

For a cluster with one pool, check initialization and the pool count.

```bash
pctl cluster show dev
```

```output
dev   running   127.0.0.1:8201
Cluster 1   initialized=true   pools=1
```

| What to inspect | Command |
| --- | --- |
| Deployment steps and heartbeats | `pctl --json cluster show dev` |
| [Partitions and leaders](pools.md#check-readiness) | `pctl --json pool show streams --cluster dev` |
| Cluster events | `pctl --json cluster events dev` |
| Service logs | `pctl instance logs asura-1 --cluster dev --tail 80` |
| Startup output | `pctl instance logs asura-1 --cluster dev --source stdout` |
| Runtime flags | `pctl --json instance flags asura-1 --cluster dev` |

### Change runtime settings

In the process table, open the menu for `asura-1` and select **Runtime settings**. For temporary debugging, set `pain_asura_log_level` to `debug`, leave **Save for this instance** unchecked and select **Apply changes**.

[![Change the log level of asura-1 from info to debug without saving it for the next restart][settings]][settings]

[settings]: ../images/rinne/en/settings.png

From the CLI, a temporary change updates `value` and keeps `startup` at `info`.

```bash
pctl instance flags asura-1 --cluster dev --set pain_asura_log_level=debug
```

```output
      "role_value": "info",
      "startup": "info",
      "value": "debug"
```

To keep `warn` across restarts, add `--persist`. Check both `startup` and `value`.

```bash
pctl instance flags asura-1 --cluster dev --set pain_asura_log_level=warn --persist
```

```output
      "role_value": "info",
      "startup": "warn",
      "value": "warn"
```

To remove the override, set the flag back to `role_value` with `--persist`.

## Data and recovery

pctl uses `~/deployment/pain` by default. Set `PCTL_HOME` before starting the console or pass `--home` to the CLI to choose another directory. Keep the setting consistent across commands.

**Keep the original Yama catalog.** Yama persists the cluster number, member IDs, initialization state, pool plans and allocation counters in its instance's `data/` directory. A restart changes the heartbeat session. Wait for new heartbeats and Raft leaders before accessing the pools. If the catalog is missing, restore it along with the corresponding Asura state. A stand-alone Yama needs `--pain_yama_cluster_id` on every start and `--pain_yama_create_if_missing` only on first deployment.

pctl reserves a positive 32-bit cluster number in `PCTL_HOME/cluster-sequence.json` when it creates or copies a cluster. Keep the sequence file even after deleting a cluster. Separate managers have independent number spaces. Coordinate numbers across deployments that need to recognize each other's IDs. Schema 3 configurations and the new wire and disk formats require a coordinated upgrade. The current release has no in-place migration from UUID-based metadata.

Oni's default `memory://` store loses data on shutdown. With `local://data`, it validates each record's ID and owner and reopens existing replicas as sealed. A repeated create for the same ID and server preserves the payload. Deleting a cluster removes its configuration, binaries, logs and data.

See the [detailed Chinese operations guide](../cn/deployment.md) for agent recovery, monitoring and the full command reference.
