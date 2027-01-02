---
illustration: deployment.svg
description: Deploy and scale with Rinne or pctl.
---

# Deploy and manage Pain

Use Rinne, the standalone web console, to manage Linux clusters. The diagram shows the default single-host setup. For a local CLI deployment, follow the [quickstart](quickstart.md).

![One Yama, three Asura instances and one Oni on a single host. Yama probes each Asura and Oni instance.](../images/cluster-topology.svg)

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

Open the printed URL on this host. With a single cluster, Rinne opens its **Overview** if deployed or its configuration if still a draft. With zero or multiple clusters, Rinne opens **Cluster management** (`#/`).

**Overview** shows machine, running process, online member and ready pool counts. Select a machine IP to inspect [host resources](#host-resources) and this cluster’s roles, process states, PIDs, uptime and heartbeats on that machine. **All machines** groups deployed clusters by machine. Cluster performance and capacity charts still display **Sample data**.

**Rinne has no login.** Anyone with access can deploy executables, control processes and read logs. Only expose it to a trusted network. Select any screenshot below to see it at full size.

### 1. Add the local machine

Select **Create cluster** and name it `dev`. Leave **Remote machine list** empty, select **Include this machine**, enter `127.0.0.1` and keep the default package. Select **Prepare and continue**. The role editor opens once the local pctl daemon is ready.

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

Wait for **Running processes** to show 5/5 on **Overview**. Open **Instances** and select an instance name to view its logs and startup arguments. For Asura and Oni, the details also show membership and the last heartbeat time. The process table marks members that go offline.

[![Five running processes in dev with a Create pool button below the table][running]][running]

[running]: ../images/rinne/en/running.png

### 4. Create the first pool

Select **Create pool** on the **Pools** page or below the process table. [Enter the name](pools.md#create-in-rinne) `streams` and keep three replicas per partition. Once the pool is **Ready**, select **View partitions**, then [copy the endpoint](pools.md#connect-a-client).

[![The ready streams pool with 12 partitions, three replicas per partition and View partitions on the right][pools]][pools]

[pools]: ../images/rinne/en/pools.png

Use `pctl web status` to find the console and `pctl web stop` to stop it. Stopping Rinne leaves both the daemon and clusters running. The service IP in the machine list is independent of the console address.

## Select a package

Use matching pctl and core packages (management API 9). The member startup flags and heartbeat RPCs have changed. Upgrade pctl, Yama, Asura, Oni, sad and SDK clients together.

Both `sad` and `pctl --json` use `asura` and `oni` in `node.role`. These values match the executable names and the `--role` choices for `sad yama register-node`. See [member startup and probing](#register-and-probe-members) for the required IDs.

The JSON output from `sad` provides the numeric code in `header.status` and diagnostics in `header.message`. When pctl forwards a core failure, `pctl --json` retains the original number in `error.status` and maps it to a management error category in `error.code`. See [SDK error handling](sdk/index.md#error-handling) for retry rules.

Run `./z.py install management` to install `pctl`, `rinne` and `pctl-daemon` together. Build or install an individual program by name, for example `./z.py build rinne` or `./z.py install pctl-daemon`. Only building Rinne requires Node.js and npm. Use Node.js 20 or later. The first build installs the locked frontend dependencies automatically and embeds the assets in `rinne`. Deployed hosts need no frontend tools.

Each executable reports its own version and SHA-256 with `--json version`. The Web endpoint `GET /api/v1/version` reports the running Rinne build, even after the file has been replaced.

Use `./z.py install core` followed by `scripts/package_core.sh` to package Yama, Asura, Oni, sad and `pain-core.json`. A [release workflow](../../.github/workflows/release.yml) attaches the Linux x86-64 package and its SHA-256 checksum to published releases.

Import archives only from trusted sources. The manager accepts local uploads, HTTP(S) URLs and absolute paths on SSH hosts. It checks the manifest, executables and management API, then deduplicates by SHA-256. The first deployment pins the binaries for that cluster. Reinstalling the default package leaves existing clusters on their pinned versions.

```bash
pctl --json package import --name pain-core.tar.gz < output/pain-core-linux-x86_64.tar.gz
pctl --json package list
```

## Deploy to multiple hosts

The browser only talks to Rinne. Rinne and `pctl` both call the same Rust library to manage the catalog and coordinate cluster operations. Each calls the daemon on the target machine directly over HTTP. Rinne runs without invoking the CLI for requests. The CLI works with Web stopped.

Preparation starts or reuses a daemon on each selected host. Select **Include this machine** to run Pain on the management host. Its daemon listens on a free loopback port by default, separate from the service IP. With only remote hosts selected, the management host can leave its daemon stopped. Deployment, startup and expansion recheck the machines. Control the local service independently with these commands.

```bash
pctl daemon start
pctl --json daemon status
pctl daemon stop
```

**Run one daemon per machine** under a fixed, unprivileged Linux account. All clusters managed together share that daemon. Choose the working directory and listening address before the first start. On success, the daemon records both IDs, its working directory and its address in `~/deployment/pain/machine/owner.json`. The path uses the account home from the system user database, independent of `HOME` and `PCTL_HOME`. Keep this directory private and local to the machine, even after stopping the daemon or deleting the last cluster.

The running daemon reports `role` (`daemon`), `pid`, `url`, `healthy`, the local `otlp_endpoint` and two IDs. You can still check both IDs with `daemon status` after a stop.

- `machine_id` identifies the machine across restarts, upgrades and deployments.
- `manager_id` identifies the management directory. Keep the manager's `PCTL_HOME/catalog-id.json` with the cluster configuration. Changing the console address preserves this ID.

Only one daemon can bind the machine socket in each Linux network namespace, even across accounts and ports. After a stop, ownership checks depend on using the original account. On a conflict, check that account, the registered paths and the listening address. Restore any missing registration or settings. Older installations keyed by address and port have no in-place migration. Use fresh machines or isolated containers for testing.

In **Create cluster → Prepare machines**, paste private IPv4 addresses or hostnames into **Remote machine list**. Separate entries with newlines, commas or spaces. To include the manager as the first machine, select **Include this machine**. The manager previews the list without DNS lookups or connections to the targets.

| Input | Preview |
| --- | --- |
| `10.0.0.12-14` | Three hosts ending in 12, 13 and 14 on the default port (8080) |
| `node[01-03]:8181` | node01 through node03, all on port 8181 |
| `node07, 10.0.0.25:8081` | node07 on the default port and the second host on 8081 |

The 96-machine limit includes local and existing machines. Identical entries keep their first position. Templates follow preview order. Scaling out preserves existing addresses and their order.

**Prepare and continue** resolves hostnames on the manager and checks every machine, including those without assigned roles. All machines must be ready before you can assign roles. Going back preserves the results. Canceling the wizard leaves the daemons running for reuse.

If preparation fails, select **Errors only** to filter the list. Click a reason such as **Port in use** to see suggested fixes and copy the original error. Press Esc or click outside the popover to close it. Fix the affected machines and select **Retry failed machines**.

**Behavior change.** Creating, editing or copying a draft now prepares all target machines and may install or start remote agents over SSH. To check machines independently, repeat `--machine` for remote `host:port` entries and optionally include one local address without a port. Include the port on each remote range and quote expressions to protect brackets from shell expansion. This requires no core package, allocates no cluster number and starts no Yama, Asura or Oni processes.

```bash
pctl --json machine prepare --machine 10.0.0.11 --machine '10.0.0.12-14:8080' --machine 'node[01-03]:8181'
```

The manager validates the list before contacting workers. Results appear in input order under `data.machines`. On partial failure, the command exits with a nonzero status. Check `ready`, `error` and the optional `issue` in `error.machines` and retry just the failed addresses. Each successful row includes `machine_id`. The manager records the ID, one fixed IPv4 address per machine, the agent port and the preparation time in the `machines` table. Reuse the same mode and port for that address.

If a port is in use (`occupied`), verify the address and the listening service. For an unverified daemon (`identity`), a different manager (`owner`) or an installation directory that cannot be reused (`directory`), preserve the deployment and check the account, manager and directory. For a registration conflict (`registered`), retry with the registered settings.

Allow non-interactive SSH from the manager to each remote IP and open the required ports on a trusted network. The manager reuses healthy agents with the same owner and build. If a connection is refused, it checks `~/deployment/pain/machine/agent/` on the remote machine, then installs or restarts the agent as needed. It refuses to replace other services and agents belonging to another manager. SSH transfers only `pctl-daemon`. The agent directly handles core installation, process control and log reads. Workers need neither the CLI nor the console. The endpoints have no authentication.

To start an agent manually, read `data.manager_id` from `pctl --json daemon start` on the manager. Copy the same `pctl-daemon` to a dedicated working directory on the remote host, enter that directory and set `MANAGER_ID` to the manager ID.

```bash
./pctl-daemon --home "$PWD" start --listen 10.0.0.12:8080 --manager-id "$MANAGER_ID"
./pctl-daemon --home "$PWD" --json status
```

The management database stores the cluster definition, machine order and port reservations. Each daemon keeps a committed schema 5 snapshot in `nodes/<deployment_id>/cluster.json` alongside its executables and instance directories. On the management host, the daemon verifies the saved configuration and hard-links pinned files when possible. Remote daemons receive the package over HTTP.

Each daemon stores both IDs and its address in `daemon/settings.json`. It checks both IDs on every node operation. If a different machine takes over an IP, the manager refuses to overwrite the original registration. Stopping a daemon leaves its Pain processes running. Their status becomes `unknown`, and logs and runtime settings are unavailable until the daemon returns. Restart it with the same home. For an automatic installation, run `./pctl-daemon --home "$PWD" --json status` inside `~/deployment/pain/machine/agent/`. Replace `status` with `stop` or `start` as needed.

The manager compares its sibling `pctl-daemon` with the agent by SHA-256. Check the file with `pctl-daemon --json version`. The running daemon returns its version and digest in the `X-Pctl-Version` and `X-Pctl-Build` headers on `/health`. Replacing `pctl` or `rinne` alone leaves daemons running. Restart Web after replacing `rinne`. After replacing the manager's daemon executable, use `pctl daemon stop` and `pctl daemon start` to load it locally.

In a deployed cluster, open **Machines**. Rinne uses HTTP to identify running remote daemons whose machine and manager IDs match but whose builds differ from the manager’s. Select **Upgrade all** to upgrade the marked machines together, or select an IP and choose **Upgrade daemon** for one machine.

Review the addresses, manager ID and target build before selecting **Confirm upgrade**. Cancel to keep the current programs. Management access to each affected machine pauses briefly for all clusters sharing its daemon. Core instances keep running. The page refreshes after the upgrade. Open **Events** to check the results and backup paths.

Before approving an upgrade, check the manager ID, affected machines and builds. For `confirmation_required` with `error.impact.kind` set to `upgrade_agents`, review `error.impact.agents` and repeat the same command with `--confirm <error.confirm>`. A change in operation or inventory requires fresh approval. Each upgraded agent backs up its executable and settings. The `backup` field in the machine preparation result gives the directory. Deployment directories stay in place and their ports remain reserved.

## Deploy three Yama replicas

In Rinne, open **Yama**, select the hosts and enter the count on each. Choose 1 (the default), 3 or 5 replicas in total. A three-replica group needs two connected replicas and a five-replica group needs three. Place each replica on its own host to tolerate host failures. The Asura replica count for each pool is independent.

The CLI distributes new Yama replicas across the machines in order. This example also places one Asura on each machine and an Oni on the first.

```bash
pctl cluster create ha --yamas 3 \
    --machine 10.0.0.11 --machine 10.0.0.12:8080 --machine 10.0.0.13:8080 \
    --place asura-2=10.0.0.12 --place asura-3=10.0.0.13
pctl cluster deploy ha
pctl --json cluster show ha
```

Use `--place yama-2=10.0.0.12` and `--port yama-2=9202` to set a specific endpoint. Omit the machine and placement options to test on one host. Deployment fixes the Yama membership. Only Asura and Oni support `cluster scale`.

pctl starts all Yama replicas, then waits for a leader before registering members. Use the stable `data.endpoint` for clients. With multiple replicas it takes the form `list://IP:port,IP:port,...`. The manager also writes one address per line to `yama.servers`. The current leader appears in `data.yama_leader`, or `null` if unavailable. Route queries can fail briefly during elections. Wait for fresh heartbeats and check `pools[].ready` after a leader change.

To restart one replica, run `pctl instance restart yama-2 --cluster ha` and review the quorum warning before confirming. When recovering one process at a time, replicas can start before a quorum is available.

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

## Register and probe members

For an external member, run `sad yama register-node` with `--role asura` or `--role oni` and its listening address. Use the cluster ID and the returned `node.id` at startup. Both must be nonzero. The two roles have separate ID sequences.

| Service | Required identity flags |
| --- | --- |
| Asura | `--pain_asura_cluster_id`, `--pain_asura_id` |
| Oni | `--pain_oni_cluster_id`, `--pain_oni_id` |

For managed members, pctl saves the assigned ID in `node-id.json` in each instance directory on its host. The suffix in a name such as `oni-2` can differ from that ID. Neither service needs the Yama address. SDK clients can still use the manager’s `yama.servers` file or a discovery URI.

Each Yama replica must be able to reach every registered endpoint. By default the leader calls `Heartbeat` every 1000 ms and marks a member offline after 5000 ms without a valid response. Set `--pain_yama_heartbeat_interval_ms` and `--pain_yama_heartbeat_timeout_ms` on Yama. The interval must be positive and shorter than the timeout.

A successful `/health` check means the local service is running. Check `membership.online` for Yama’s view. A managed member with a saved ID can start while Yama is down. A restarted Asura waits for Yama to call `AssignReplicas` before it can recover its groups. Yama counts only running replicas in subsequent heartbeat responses.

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

Oni currently tracks numbers in memory. Retry `add-disk` after restarting it. No device is opened or formatted. Yama keeps the registered numbers across restarts. Yama logs unregistered disk numbers while accepting known disks in the same response. Check `registered` and `reported` with `cluster show`.

## Inspect a deployment

Choose **View details** to follow the current attempt. **Operation history** lists deployments, expansions, starts, stops and restarts. Each retry gets a new `operation_id`. Use **Copy operation ID** to look up the same attempt in the CLI. Open a row or its associated event to inspect the configuration revision, ordered steps, durations and errors. If a launch fails, the manager saves up to 40 lines and 8 KiB from that attempt's standard output. These records survive event loss and stay until you delete the deployment.

In **Events**, filter by **Success**. The newest events appear first. Look for the creation of `streams` just above the completed deployment of `dev`.

[![Successful events from creating the cluster configuration through startup, initialization and pool creation][events]][events]

[events]: ../images/rinne/en/events.png

Rinne starts with the latest 50 events. Level, instance and source filters cover all retained history. Use **More filters** to match the exact event kind or object, or to set the receipt time range. Enter times in the browser's time zone. The range includes the start and excludes the end. The table shows when events occurred. Text search covers only the rows you have loaded.

Select **Load earlier events** to read up to 50 more at a time. When browsing history, select **View new events** to return to the latest records. Setting an end time stops live updates. If the query expires or the cluster is recreated, select **Run query again** to see the retained records. Select a row to inspect the associated operation or event details such as source and receipt time.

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
| Recent operations | `pctl --json cluster operations dev --limit 10` |
| Older operations | `pctl --json cluster operations dev --cursor "$next_cursor"` |
| One attempt | `pctl --json cluster operation dev "$operation_id"` |
| Cluster events | `pctl --json cluster events dev` |
| Service logs | `pctl instance logs asura-1 --cluster dev --tail 80` |
| Startup output | `pctl instance logs asura-1 --cluster dev --source stdout` |
| Runtime flags | `pctl --json instance flags asura-1 --cluster dev` |

`GET /api/v1/clusters/dev/operations` returns the same `data.operations` as the CLI, ordered by start time and ID, newest first. Use `limit` for a page size of 1 to 100 (default 25). Pass `data.next_cursor` as `cursor` until it is null. Cursors belong to one deployment. Use `GET /api/v1/clusters/dev/operations/{operation_id}` for steps and output. The `deployment` field in `cluster show` mirrors the latest operation shown in Rinne. It is null when no attempt is shown. Editing a draft clears the preview. A successful stop after a partial deployment keeps the original failure visible.

Each operation and step has a `status`, `started_at_ms`, `finished_at_ms` and `error`. The end time is null while `running`. The final status is `succeeded`, `failed` or `interrupted`. Operations also record the configuration `revision` used for that attempt, the `action`, the target `instance` and any `error_code`. Details include `steps` in `step_no` order and any captured `output`.

### Host resources

Open **Machines** to see CPU, memory, disk I/O and network traffic. Select an IP to see the sample time, rates in each direction and trends. Values cover the entire machine, including other clusters and applications. This works without `--monitoring` or Prometheus.

Each `pctl-daemon` samples its host every 3 seconds. CPU usage excludes idle time and I/O wait. Memory usage is `1 − MemAvailable / MemTotal`. Disk rates count bytes read and written on whole disks, excluding partitions and stacked software devices. Network rates count bytes received and sent on non-loopback interfaces, using the lower interfaces of bridges, bonds and VLANs. Each rate card shows the sum of both directions.

The **1 hour**, **24 hours** and **7 days** charts average readings over 1 minute, 15 minutes and 1 hour respectively. For shorter histories, the chart shows the available time span at the finest resolution that covers it. For the first 6 minutes after startup, the chart shows readings every 3 seconds.

The daemon keeps history in memory and continues sampling when you close the browser or stop Rinne. Restarting the daemon clears its history. Rates require two samples. A dash indicates a missing reading.

For existing deployments, update Rinne and [each machine’s daemon](#deploy-to-multiple-hosts). Opening **Machines** never triggers an upgrade. If readings remain unavailable, check the daemon status on that machine and the deployment account’s access to `/proc` and `/sys`.

### Collect node events

Start Rinne with `pctl web start`. It polls the node daemons in the background every second, even with the browser closed. The same API serves local and remote nodes. A remote-only cluster needs neither a daemon on the manager nor a connection from the nodes back to Rinne.

Use `pctl --json cluster events dev --source yama` to read member heartbeat events. Each new Yama leader uses the first valid heartbeat from each Asura or Oni as a baseline. Yama emits one `pain.member.offline` (warning) on timeout and one `pain.member.online` (success) on recovery, even if nobody checks cluster status. Routine heartbeats and individual I/O successes or failures produce no events.

Rinne polls only machines assigned a Yama instance. Yama writes to `yama.log` first. An OTel worker sends batches over OTLP/HTTP to the local daemon's loopback address, even with tracing disabled. Events may be lost while the receiver is unavailable. Read the log in Yama's instance directory or run `pctl instance logs yama-1 --cluster dev` once the daemon is back. Each event includes the member's role, ID and endpoint in `attributes`. Filter by instance name, such as `--instance oni-1`, for managed members.

Recovery events include the `trace_id` and `span_id` of the heartbeat request. With tracing enabled, look up the trace in Jaeger and match the span ID to `Heartbeat`. Timeouts detected by the background check have no associated request.

`pctl web stop` pauses collection and periodic cleanup. The CLI can still query the management database. Each daemon holds up to 1,024 pending events across all deployments. It rejects new events when full and loses the queue on restart. Rinne drains what remains when it starts again. Check `daemon/stdout.log` on the node and `web/stdout.log` on the manager for diagnostics. If the original OTLP port is unavailable when the daemon restarts, existing Yama processes pick up the new endpoint on their next start.

### Query events

Use the CLI to read the full retention window on the manager, even when Rinne, the daemons and Yama are offline. The last two examples use non-null values from a previous successful response.

```bash
pctl --json cluster events dev --since 24h --level error --limit 50
pctl --json cluster events dev --cursor "$next_cursor"
pctl --json cluster events dev --after "$checkpoint"
```

`GET /api/v1/clusters/dev/events` uses the same parameters without the leading `--`, for example `?since=24h&level=error&limit=50`.

| Options | Meaning |
| --- | --- |
| `--since`, `--until` | Filter by receipt time `received_ms`, including the start and excluding the end. Use Unix milliseconds or pass a relative start such as `30m`, `24h` or `7d`. The default covers all retained events |
| `--level`, `--source`, `--instance`, `--kind`, `--object` | All supplied fields must match exactly. Levels are `info`, `success`, `warning` and `error`. Management events have source `pctl`. Use `--kind finish` for operation outcomes |
| `--limit` | Return 1 to 500 events per page, default 100, in descending event ID order |
| `--cursor` | Continue within the same time range and ID ceiling, keeping the filters and page size |
| `--after` | Read events beyond the previous ceiling with the same filters and page size, including events added during pagination |

Check the exit status, `api_version` 2 and `ok` before reading `data.events`. Follow `next_cursor` until it is null. Save `checkpoint` only after processing the final page, even when no events matched. Queries with `--until` have no checkpoint. Use either continuation option by itself.

For live views, the first page of a multi-page query without an end time also provides `head_checkpoint`. Pass it to `--after` to follow new arrivals while paging through the original history with `next_cursor`. Consumers that need a complete history should save `checkpoint` after the last page.

Deduplicate by `(deployment_id, id)` and keep the decimal `id` as a string. Each event has an occurrence time `time_ms`, an affected `object`, an optional `instance` and structured `attributes`. The `error` field holds a code. Look up `operation_id` for diagnostics. Cluster status queries sample process health and may miss brief process outages.

`from_ms` and `until_ms` describe the effective window. A null end means no explicit upper time bound. `history_limited` indicates that retention clipped the range. If a deployment was recreated or the start of a poll has expired, `cursor_expired` (HTTP 410) signals a gap. Record the gap and query again by time. Events are best effort. Check live state with `cluster show` and use service logs for diagnosis.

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

## Management database

The CLI and Rinne on a single management host share one directory and one database. On first use, bundled SQLite creates `$PCTL_HOME/pctl.sqlite3` with WAL and foreign keys enabled. Use a local filesystem. Remote workers do not need database credentials.

To use MySQL 8.0.16 or later or PostgreSQL, provision a dedicated empty database with permission to create tables and read and write rows. Before first use, put the following settings in `$PCTL_HOME/pctl.toml` on the management host.

```toml
[database]
url_file = "manager-db.url"
```

Relative paths start at `PCTL_HOME`. The management account must own the regular file `manager-db.url` with mode `0600`. Store one URL in it. Replace the example user, password and host, and percent-encode special characters.

- `mysql://pctl:password@db.example.com:3306/pain?root_cert_path=/etc/pain/mysql-ca.pem`
- `postgresql://pctl:password@db.example.com:5432/pain?sslmode=require`

The MySQL example uses a CA certificate at `root_cert_path` on the manager. The PostgreSQL example verifies the server against the bundled public roots.

Run `pctl --json cluster list` to check the connection. A new catalog returns an empty list. Use one management host per database. Keep the database, `catalog-id.json` and the management directory together. If the database goes missing or the ID does not match, restore the original database and directory. Connection errors never trigger a fallback to SQLite. Use an empty management directory, an empty database and unregistered machines to test management schema 3. There is no in-place migration from previous catalogs or file-based storage.

The database holds machine registrations, cluster numbers, layouts, ports, templates, persistent flags, package metadata and pinned versions. Preparation commits each machine independently. Configuration changes reserve ports in the same transaction. Stopped deployments retain their ports. Deletion releases names and ports and retains the machines. Each edit, expansion or persistent flag change increments `revision`. Temporary flag changes affect only the live process. Expansion commits the desired layout, revision and operation together. The database stores operations, steps and events. Events commit separately. An event failure or expiry leaves the operation intact. Deleting a cluster removes that deployment's history.

### Set event retention

Add the following section to `$PCTL_HOME/pctl.toml` on the manager. It can be the only section when using SQLite.

```toml
[events]
retention_days = 7
```

The default is seven rolling 24-hour periods. Use a positive integer such as 3, 30 or 90. Retention uses `received_ms`. Invalid settings report an error and prevent cleanup. Queries exclude expired rows immediately. Each append cleans up the current deployment. Rinne also checks for expired rows at startup and every minute, including on idle deployments. Each pass removes up to 256 of the oldest expired rows per deployment. Extending retention cannot restore data below the cleanup boundary. Service logs rotate independently.

An interrupted command may already have taken effect on a worker. Only a new owner of the deployment lock can mark an unfinished attempt and its active step as `interrupted`. No command is replayed automatically. Check process IDs, membership, heartbeats and pools with `pctl --json cluster show dev`. After fixing the cause, retry an incomplete first deployment with `pctl cluster deploy dev`. For an interrupted expansion with a committed layout, `pctl cluster start dev` starts missing instances while preserving running processes.

## Data and recovery

pctl uses `~/deployment/pain` by default. Choose a different directory with `PCTL_HOME` or `--home` before starting the daemon for the first time. Use the registered directory for all subsequent commands.

**Keep the entire Yama replica directory.** Each replica's `data/yama-<cluster_id>/` directory contains the RocksDB catalog, Raft log, election metadata and snapshots. Restore missing data along with the corresponding Asura state. The old single-record RocksDB layout cannot be opened directly. After a restart or leader change, wait for fresh heartbeats and partition leaders before accessing pools.

For a manual three-replica deployment, give each Yama process a separate working directory and a distinct `--pain_yama_listen_address`. Use the same nonzero `--pain_yama_cluster_id` and fixed peer list on every replica, for example `--pain_yama_raft_peers=127.0.0.1:9201,127.0.0.1:9202,127.0.0.1:9203`. Each address must appear in the list. Use `--pain_yama_create_if_missing` only on first deployment. Keep the original address, configuration and directory on restart.

Yama uses braft for elections and replication. Only the leader with a valid lease and a recovered catalog returns HTTP 200 on `/health`. Other replicas return 503. Use `/health?replica=1` to check whether a replica process responds. Clients can use the full `list://` address or a Consul service that publishes only addresses passing `/health`. After a leader change, retry `sad yama register-node` with the same role and endpoint to retrieve the original ID.

pctl reserves a positive 32-bit cluster number in a separate database transaction for each new or copied cluster. A failed creation may skip a number. Deletion never recycles it. Keep the original sequence when restoring a catalog. Independent managers have separate number spaces. Coordinate numbers across deployments that need to recognize each other's IDs.

Oni's default `memory://` store loses data on shutdown. With `local://data`, it validates each record's ID and owner and reopens existing replicas as sealed. A repeated create for the same ID and server preserves the payload. Deleting a cluster removes its configuration, binaries, logs and data.

See the [detailed Chinese operations guide](../cn/deployment.md) for agent recovery, monitoring and the full command reference.
