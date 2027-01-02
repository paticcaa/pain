# <img src="pctl/web/assets/logo.svg" width="40" height="40" alt="" align="top"> Pain

[![Linux](https://github.com/paticcaa/pain/actions/workflows/ubuntu.yml/badge.svg)](https://github.com/paticcaa/pain/actions/workflows/ubuntu.yml)
[![Coverage Status](https://coveralls.io/repos/github/paticcaa/pain/badge.svg)](https://coveralls.io/github/paticcaa/pain)

A high-performance distributed storage system designed for scalability and reliability.

[Official documentation](https://paticcaa.github.io/pain/en/) · [简体中文](https://paticcaa.github.io/pain/) · [C++ API reference](https://paticcaa.github.io/pain/en/sdk/cpp/api/)

## System Requirements

Use Linux x86-64 with AVX2, Python 3, a C++23 compiler and Rust 1.89 or later
with Cargo. Local process management requires `/proc` and pidfd support.
Building Rinne from source also requires Node.js and npm. Use
Node.js 20 or later for the frontend dependencies.
Docker Compose is only needed for the optional monitoring stack.

On Ubuntu 24.04, install a Rust toolchain and the following build tools.

```bash
sudo apt-get update
sudo apt-get install -y build-essential gcc-13 g++-13 git curl zip unzip tar pkg-config \
    autoconf autoconf-archive automake libtool libltdl-dev flex bison nasm yasm \
    python3 python3-venv python3-pip libelf-dev
```

The first C++ build uses `VCPKG_ROOT` if set, otherwise `~/vcpkg`.
`./z.py` clones [Microsoft vcpkg](https://github.com/microsoft/vcpkg) when
the default directory is missing and bootstraps the tool if needed.
Projects can share this checkout. Keep the full Git history so vcpkg can
resolve the baseline in [vcpkg.json](vcpkg.json) without switching branches.
Install CMake 3.25+ and Ninja or
let `./z.py` fetch missing tools through vcpkg. The first build needs network
access to fetch sources, build tools and Cargo crates.

For formatting and linting install clang-format 16, clang-tidy, rustfmt and
Clippy. The `cov` preset uses GCC and LCOV 2. The
[CI setup](.github/scripts/install-deps.sh) lists the Ubuntu packages.

## Build and Development

Run from the repository root. The compiler follows `CC` and `CXX`.

```bash
./z.py show
./z.py build                         # all programs, SDK, examples and tests
./z.py build pain-binary             # Yama, Asura, Oni and sad
./z.py build pain pain_demo
./z.py test                          # six CTest targets and the Cargo workspace
./z.py test test_oni test_yama
./z.py test --preset cov             # writes build/cov/coverage.lcov
./z.py install                       # core and management packages in output/bin
```

| CMake preset | Configuration | Use |
| --- | --- | --- |
| `debug+asan` | Debug with AddressSanitizer | Default for build, config and test |
| `debug` | Debug | Ordinary debugging |
| `cov` | Debug with GCC coverage | LCOV and Coveralls |
| `relwithdbg` | RelWithDebInfo | Optimized builds with symbols, used by install |

Select a preset with `--preset` or `-m`. C++ executables go to
`build/<preset>/bin/`. Cargo uses its release profile for `relwithdbg` and
its debug profile for other presets. The C++ sanitizer flags apply only
to project targets. By default all presets reuse vcpkg's
`x64-linux-release` dependency builds.

```bash
./z.py config --clean --preset debug       # reconfigure with a fresh CMake cache
./z.py build -m relwithdbg sad
./z.py build --cache-dir build/cache yama
./tools/compile_commands.sh                # compilation database for clangd
./z.py format
./z.py lint
```

Use `VCPKG_DEFAULT_BINARY_CACHE` or `--cache-dir` to share a vcpkg binary
cache. Set `CMAKE_BUILD_PARALLEL_LEVEL` and `VCPKG_MAX_CONCURRENCY` to bound
parallelism. The shortcuts `b`, `t`, `i`, `s`, `f` and `l` select build, test,
install, show, format and lint.

The Microsoft registry supplies the default dependency set. The
[project registry](https://github.com/paticcaa/vcpkg-registry) provides
`uuid-v4`, `spdk` and an extension of Microsoft's `opentelemetry-cpp` recipe
with the `stl-cxx23` and `abi-v2` features. The two Git baselines are in
[vcpkg.json](vcpkg.json) and [vcpkg-configuration.json](vcpkg-configuration.json).
SPDK 26.09 needs the pinned DPDK 26.7 ABI.

A full build compiles `dpdk_hello_world`, `ec_demo`, `spdk_nvme_hello_world`
and `nvmf_tgt`. A new build directory configured for just the services or
unit tests skips the hardware dependencies. Use `./z.py config --hardware`
to enable them explicitly. **The SPDK NVMe example writes to storage and
can reset a zone.** Building and testing Pain never launches these examples.

### CMake targets

Each module owns its [target declarations](src/CMakeLists.txt). The
[`add_target` helper](cmake/AddTarget.cmake) creates a library by default.
`EXECUTABLE` creates a program and `TEST` registers a GoogleTest executable
with CTest. For example, [Oni](src/oni/CMakeLists.txt) uses
`FILES *.cc|main.cc` to exclude its entry point from the library. Additional
exclusions are separated by `|`. Protocol files generate C++ sources, and
`version.cc.in` is configured as `version.cc` in the build directory.

`ALIAS` sets the namespaced target name. `GROUP` creates a build target
such as `pain-binary` and names the install component for targets marked
`INSTALL`. Use `LINKS`, `INCLUDES`, `OPTION` and `DEFINE` for dependencies,
include directories, compile options and definitions. All four accept
`PUBLIC`, `PRIVATE` and `INTERFACE`.

For shared libraries, start with a fresh CMake cache so the SDK and
services use `x64-linux-dynamic` and share one brpc runtime. Build the
hardware examples and deployment package with the default static settings.

```bash
./z.py config --preset debug --clean -DBUILD_SHARED_LIBS=ON
./z.py build --preset debug pain-binary pain_demo
./z.py test --preset debug
./z.py config --preset debug --clean       # restore the defaults
```

### Management package

The management package contains three independent programs.

| Program | Where to install it | What it does |
| --- | --- | --- |
| `pctl` | Management host | CLI, JSON output and local service commands |
| `rinne` | Management host with Web enabled | Console assets and browser API |
| `pctl-daemon` | Each managed host, also staged on the management host | Runs the assigned Pain processes, serves their logs and manages runtime flags |

Rinne and the CLI share [pctl-control](pctl/src/lib.rs). Each reads the same
catalog, coordinates deployments and calls the target daemon directly over
HTTP, including for local instances. The browser connects only to Rinne.
A management host without local instances can manage remote hosts with
its own daemon stopped.

Only building Rinne needs Node.js and npm. It runs `npm ci` using the
[frontend lockfile](pctl/web/package-lock.json). These commands work without
a C++ toolchain, vcpkg or a system `protoc`. Install a C compiler for the
bundled database and TLS dependencies. The loopback tests also use `cc` to
isolate test accounts and daemon sockets.

```bash
./z.py build pctl pctl-daemon  # headless CLI and daemon
./z.py build rinne             # standalone console with embedded assets
./z.py test test_pctl          # Rust unit and CLI contract tests
./z.py install management      # all three programs under output/bin/
./z.py test test_pctl_package  # management package tests on loopback
```

`test_pctl` runs the catalog contract on SQLite. To include MySQL and
PostgreSQL, set `PCTL_TEST_MYSQL_URL_FILE` and `PCTL_TEST_POSTGRES_URL_FILE`
to absolute paths of private [connection files](docs/en/deployment.md#management-database).
For `test_pctl_integration`, `PCTL_TEST_LIFECYCLE_URL_FILE` selects the database
for the full lifecycle case. Each file must point to a separate, disposable
empty database. Tests create tables and leave them in place.

To replace one program, pass its name to `./z.py install`. For example,
`DESTDIR=/tmp/pain-stage ./z.py install pctl-daemon` stages just the
worker executable. The [Cargo workspace](pctl/Cargo.toml) uses
[Cargo.lock](pctl/Cargo.lock) with `--locked`. Each program's `--json version`
command reports its own build and SHA-256. The CLI and console also report
the default [core version](src/pain-core.json).

## Deployment

Use matching pctl and core packages (management API 9). The member startup
flags and heartbeat RPCs have changed. Upgrade pctl, Yama, Asura, Oni, sad
and SDK clients together.
See [SDK error handling](docs/en/sdk/index.md#error-handling) for retry rules.

Pain-defined gflags now
use `pain_<module>_<name>`, for example `--pain_asura_log_level=info`. Update
manual launch scripts too. Third-party flags keep their original names.
Create clusters with Rinne or `pctl cluster create` to generate the required
schema 5 configuration with a revision and pinned machine IDs. Older UUID-based metadata, Raft groups and chunk files
cannot be opened by this version. Use a fresh deployment for testing.

After `./z.py install`, start `./output/bin/pctl web start --open` and use the
printed URL. The console uses your browser’s preferred language when available
and falls back to English. Choose **English** or **简体中文** in the header to
save a preference in this browser.

By default, the CLI and Rinne share a SQLite catalog at
`~/deployment/pain/pctl.sqlite3` across all checkouts. To use MySQL or
PostgreSQL, [configure the database](docs/en/deployment.md#management-database)
before first use. Start with an empty management directory. There is no
in-place migration from file-based catalogs. Open **System information** in the header to see the active
**Data directory**. To choose a directory, set `PCTL_HOME` or pass `--home`
before first use.

Run one daemon per machine under a fixed Linux account. Clusters managed
together share it. Keep the account's local `~/deployment/pain/machine/`
directory across restarts. Changing the port or `PCTL_HOME` cannot create
a second installation. See [machine registration](docs/en/deployment.md#deploy-to-multiple-hosts)
before preparing an existing host.

Choose **Create cluster** and follow the two steps.

1. Paste private IPv4 addresses or hostnames into **Remote machine list**.
   For example, select **Include this machine** on `node01` and enter
   `node[02-03]`. Check the preview, then select the installed core or
   **Import package** to load a local archive, an HTTP(S) URL, or an
   absolute path on an SSH host. Select **Prepare and continue**.
   The manager resolves hostnames to IPv4 addresses. It starts a local daemon
   if selected and uses passwordless SSH to install or start remote daemons as needed.
   Retry any failed machines before assigning roles.
2. Choose a template, then open the Yama, Asura and Oni tabs
   in turn. Each tab shows machines, ports and searchable role settings. The
   default on one machine is 1 Yama, 3 Asura and 1 Oni. Changes to a setting apply to
   all instances of that role, including future additions. **Save as template**
   records counts in machine order and all role values for reuse with new
   addresses and ports.

Save the configuration, review the endpoints, then choose **Deploy and start**.
**Creating, editing and copying a draft now prepare every listed machine**,
including hosts without assigned roles. To prepare machines independently,
run `pctl --json machine prepare --machine 10.0.0.11 --machine '10.0.0.12-14:8080'`.
Preparation leaves healthy daemons running even if you cancel the wizard.
It allocates no cluster ID and starts no core processes. Deployment, startup
and expansion recheck the machines. Each daemon checks both the machine
ID and the catalog ID on node requests.
Clusters in the same `PCTL_HOME` share the manager ID in `catalog-id.json`.
CLI deployments work with Web off. Changing the console address leaves agents
connected to the same manager. Use a trusted network with a compatible Linux
runtime and allow the required ports between hosts.

The manager compares the SHA-256 of its sibling `pctl-daemon` with the
running remote daemon, even when version numbers match. Updating only
`pctl` or `rinne` leaves daemons running. Restart Web after replacing `rinne`.
Before upgrading, review the manager ID, affected machines and builds.
Approval restarts the agent services and continues the original operation.
The agent keeps the previous binary and settings under `backups/`.
Deployments stay in place and core processes keep running.
See [agent upgrades](docs/cn/deployment.md#升级远程-pctl-daemon) for CLI
confirmation and recovery.

**View details** opens the latest operation's steps, timings and diagnostics.
**Events** follows configuration changes, operations, process health and
member heartbeat changes. Filter the full history by level, instance, source,
kind, object or receipt time. Text search covers loaded events. Select
**Load earlier events** to read back in batches of 50. Select a row to
inspect the event or its operation. The management database retains seven
days by default. Set `[events] retention_days` in `pctl.toml` to change it.

### Runtime settings

Open **Runtime settings** in a running instance's menu to compare its current
value, next startup value and role setting. You can change the log level and
the brpc flags `enable_rpcz`, `log_connected` and `log_connection_close` live
when the process supports them. Changes are temporary by default. Select
**Save for this instance** to keep a value across restarts of that instance.
**Restore role value** followed by **Apply changes** clears its saved override.
Other instances and copies of the cluster keep their role settings.

```bash
pctl --json instance flags asura-1 --cluster dev
pctl instance flags asura-1 --cluster dev --set pain_asura_log_level=debug
pctl instance flags asura-1 --cluster dev --set pain_asura_log_level=warn --persist
```

### Deployment packages

The [release workflow](.github/workflows/release.yml) builds and verifies
`pain-core-linux-x86_64.tar.gz` when a GitHub Release is published. It attaches
the archive and its `.sha256` file to that release. Paste the archive URL
into **Import package → URL** or import it by tag from the command line.

```bash
pctl --json package import --url "https://github.com/paticcaa/pain/releases/download/$TAG/pain-core-linux-x86_64.tar.gz"
```

Use trusted packages only. The manager uses `curl` for URLs and its
non-interactive SSH configuration for remote files. Archives must be
`.tar.gz` or `.tgz` (up to 1 GiB compressed, 3 GiB unpacked).

To build the same core package locally, run

```bash
./z.py install core
scripts/package_core.sh
(cd output && sha256sum --check pain-core-linux-x86_64.tar.gz.sha256)
```

`./z.py install` uses `relwithdbg` for the core and Cargo release for pctl.
Reinstalling does not change a cluster's pinned binaries.

### Pools and expansion

Use `pctl cluster create ha --yamas 3` for a three-replica Yama group.
Choose 1 (default), 3 or 5 replicas before deployment. For host fault tolerance,
[place the replicas on separate machines](docs/en/deployment.md#deploy-three-yama-replicas).

Before starting Asura and Oni, pctl registers their roles and listen addresses
with Yama and passes the cluster ID and assigned node ID at startup.
The Yama leader probes each registered endpoint every second by default. A member goes
offline after five seconds without a valid response. Deployment finishes
after all members respond and the cluster is initialized. Yama uses a separate
`AssignReplicas` RPC to start missing replicas on Asura.
The cluster starts with zero pools. Choose **Create pool** to create a path
namespace. The default is 12 independent Raft groups with three replicas each.
The console shows each member's heartbeat, replica count and leader count.
**View partitions** shows ranges, peers and the elected leader of each group.

Choose **Scale out** on an initialized cluster to add Asura or Oni instances on
existing or new machines. Only the new instances start. Existing pools retain
their placements. The equivalent CLI uses target totals, for example
`pctl cluster scale dev --asuras 4 --onis 2`.

**Access and data** — By default the console listens on a private IPv4 address
on port 8080, falling back to loopback. There is no login. Anyone who can
reach a pctl API can deploy executables, read logs, control processes and
delete clusters. Use a trusted network or specify `--listen 127.0.0.1:8080`
for local use. Set the service IP in the machine list separately. Stopping an
Oni instance loses its in-memory data.

**Yama recovers the same cluster and pools on restart.** Keep each Yama
replica’s `data/` directory, Asura data, the management database and `catalog-id.json`.
Keep each member's `node-id.json` so pctl can start it while Yama is down.
A restarted Asura waits for Yama to resend its assignments.
Wait for heartbeats and leaders before opening streams. Each pctl home allocates
its own cluster numbers. Deployments that exchange object IDs must coordinate
their numbers. See the [deployment guide](docs/en/deployment.md) and the
[object ID proposal](proposals/object-ids.md).

### CLI and automation

Scripts and agents can use `pctl --json` to run the same operations as Rinne.
See the [pain-pctl skill](.agents/skills/pain-pctl/SKILL.md).
To manage a cluster directly from the shell, use a unique name.

```bash
export PATH="$PWD/output/bin:$PATH"
pctl cluster create dev
pctl cluster deploy dev
pctl pool create streams --cluster dev
pctl pool list --cluster dev
pctl pool show streams --cluster dev
pctl cluster list
pctl --json cluster show dev
pctl --json cluster operations dev --limit 10
pctl --json cluster events dev --since 24h --level error
pctl instance logs asura-2 --cluster dev --tail 80
pctl instance restart asura-2 --cluster dev
pctl daemon status
pctl web status
```

Pool creation waits for all partitions to become ready. For a test cluster with
one Asura instance, pass `--replicas 1`. To choose initial range boundaries, repeat
`--split-key` in increasing order. Retrying with the same name and settings
reuses the placement plan. See [cluster and pool design](docs/cn/cluster-and-pools.md).

The management database stores cluster definitions, port reservations and
the steps of each deployment, expansion and process operation. Use the
`operation_id` from the list with `pctl --json cluster operation dev "$operation_id"`
to inspect one attempt, including startup output. Management schema 3 requires
a fresh catalog. Keep existing deployments with their original binaries.
For [event queries](docs/en/deployment.md#query-events), read `data.next_cursor` with
`--cursor` until the final page. Use that page's `data.checkpoint` with `--after`
for the next poll. Check for `api_version` 2 and keep event IDs as strings.
The management host keeps pinned binaries under
`${PCTL_HOME:-$HOME/deployment/pain}/clusters`. Each daemon keeps its assigned
processes, data and logs under `nodes/<deployment_id>/` in its own home. Rinne polls daemons
on machines running Yama for control-plane events, even with the browser closed.
Yama logs each member heartbeat timeout and recovery and sends it to the local
daemon in the background. Use `pctl --json cluster events dev --source yama`
to see these events. They work with tracing disabled.
`pctl web stop` stops the console, node event collection and periodic cleanup.
The CLI can still query stored events. Use `pctl daemon start` and `pctl daemon stop` to run or stop
the daemon independently. Install the management package with `./z.py install management` or the
core with `./z.py install core`. Each cluster keeps the core binaries from its first
deployment. See the [deployment guide](docs/cn/deployment.md) for configuration,
version compatibility, stop and delete confirmations, and recovery.

Open **Machines** in Rinne for [host CPU, memory, disk I/O and network traffic](docs/en/deployment.md#host-resources).
Each `pctl-daemon` samples its machine independently of the optional monitoring stack.

### Optional monitoring

Use the same private IP as the console for `PCTL_MONITOR_HOST` if the
monitoring UIs should be reachable on the LAN. The example binds to loopback.
Stop an existing console before changing its options. Enable trace export in
the role configuration step or specify `--tracing true` when creating a cluster.

```bash
./output/bin/pctl web start --listen 127.0.0.1:8080 --monitoring
docker compose -f deploy/monitoring/compose.yml up -d
```

Prometheus discovers deployed processes from `monitoring/targets.json`.
The console links to Jaeger on port 16686 and Prometheus on port 9090.
Run `docker compose -f deploy/monitoring/compose.yml down` to stop them.

## Software Development Kit (SDK)

Build the native C++ SDK and [example](src/examples/pain_demo/demo.cc)
from source. The [local vcpkg port](ports/pain) uses this checkout until
a release containing the CMake project is available.

```bash
./z.py build pain pain_demo
./z.py test test_sdk
```

The [standalone consumer](tests/sdk) depends only on the `pain` port.
It also builds the real `pain_demo` against the installed headers.

To use the SDK in a separate vcpkg project, declare `pain` in the manifest
and copy the two registry baselines above. Keep the package mappings for
`opentelemetry-cpp` and `uuid-v4`. Pass
`-DVCPKG_OVERLAY_PORTS=/path/to/pain/ports` when configuring CMake.
Link the exported target and include `<pain/pain.h>`.

```cmake
find_package(pain CONFIG REQUIRED)
target_link_libraries(client PRIVATE pain::pain)
```

When editing the SDK, run `./z.py test test_sdk` after source changes and
reconfigure the consumer with `-DVCPKG_OVERLAY_PORTS=/path/to/pain/build/ports`.
This overlay includes a source digest in vcpkg's binary cache key. The
direct `ports` overlay only tracks files in the port directory.

Use `pain::pain` as the SDK entry point. It includes `pain::base`, brpc and
Protobuf. Applications that only need the base utilities can link
`pain::base` directly. Both targets carry the C++23 and AVX2 requirements.
The port installs the public headers, including `pain/base/`, `pain.pb.h`
and `common.pb.h`. It does not require the storage engine, server programs,
hardware examples or Rust.

Tracing is optional. Applications can use their own OpenTelemetry provider
or call `pain::init_tracer` once at startup and `pain::cleanup_tracer` after
all work has stopped. See the [tracing example](docs/en/sdk/cpp/index.md#optional-tracing).

The [quickstart](https://paticcaa.github.io/pain/en/quickstart/) walks through creating a local cluster,
creating a pool and opening a stream. For an existing cluster, start with the
[C++ example](https://paticcaa.github.io/pain/en/sdk/cpp/). The
[API reference](https://paticcaa.github.io/pain/en/sdk/cpp/api/) is generated
from the [public headers](include/pain).

## Contributing

We welcome contributions from the community. Please refer to our [Contributing Guidelines](docs/en/contributing.md) for detailed information on how to participate in the project development.

## License

This project is licensed under the terms specified in the LICENSE file.

## Support

For technical support and community discussions, please refer to the project's GitHub Issues and Discussions sections.
