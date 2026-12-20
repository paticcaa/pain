# <img src="pctl/web/assets/logo.svg" width="40" height="40" alt="" align="top"> Pain

[![Linux](https://github.com/paticcaa/pain/actions/workflows/ubuntu.yml/badge.svg)](https://github.com/paticcaa/pain/actions/workflows/ubuntu.yml)
[![Coverage Status](https://coveralls.io/repos/github/paticcaa/pain/badge.svg)](https://coveralls.io/github/paticcaa/pain)

A high-performance distributed storage system designed for scalability and reliability.

## System Requirements

### Prerequisites

The following tools and dependencies are required for building and running Pain:

- **Bazel 8.8.2** - Build system (version pinned in `.bazelversion`)
- **Python 3** - Script execution and automation
- **Linux** with `/proc` and pidfd support for local process management
- **x86-64 with AVX2** on machines running the Pain core
- **Rust 1.89+ with Cargo, rustfmt and Clippy** only for `./z.py lint pctl` and Cargo workspace maintenance. Bazel fetches the Rust toolchain for builds and tests.
- **Docker Compose** only for the optional monitoring services

### Installation Instructions

```bash
# Install bazel
# Please refer to https://bazel.build/install
# Use the version pinned in .bazelversion; Bazelisk selects it automatically.

# Install development tools and system packages

## basic development tools
sudo apt install -y p7zip clang-format-16 ccache clang-tidy patchelf meson nasm autoconf automake libtool pkg-config

## Python related
sudo apt install -y python3 python3-pip python3-dev python3-pyelftools

## system tool
sudo apt install -y unzip

## development library
sudo apt install -y libcunit1-dev libaio-dev libssl-dev libjson-c-dev libcmocka-dev uuid-dev libiscsi-dev liblz4-dev libkeyutils-dev libncurses5-dev libncursesw5-dev libfuse3-dev libibverbs-dev librdmacm-dev libelf-dev libnuma-dev

## create clang-format symbol link
sudo ln -sf /usr/bin/clang-format-16 /usr/bin/clang-format
```

## Build and Development

### Environment Variable

```bash
export CC=$(which gcc)
export CXX=$(which g++)
```

### Core Build Commands

```bash
# set build cache dir
# /mnt/bazel_cache is default path
export PAIN_BAZEL_CACHE_DIR=/mnt/bazel_cache

# Build the project
./z.py build    # or ./z.py b

# Run test suite
./z.py test     # or ./z.py t

# Install the system
./z.py install  # or ./z.py i

# Start the management console and try to open it in a browser
./output/bin/pctl web start --open
```

### Additional Development Commands

```bash
# Display available build targets
./z.py show     # or ./z.py s

# Build specific target (e.g., sad component)
./z.py b sad

# Execute specific test suite
./z.py test test_oni    # or ./z.py t test_oni

# Run complete test suite
./z.py t

# Format source code (recommended before submitting pull requests)
./z.py format   # or ./z.py f

# Perform code quality analysis
./z.py lint     # or ./z.py l
```

For comprehensive command information, execute `./z.py -h`.

### Management package

Bazel builds the CLI and embeds the Web console in one executable. The first
build needs network access for the toolchain and crates. To work without the
Pain core, run the following commands from the repository root.

```bash
./z.py build pctl              # bazel-bin/pctl/pctl, dbg by default
./z.py test test_pctl          # Rust unit tests and CLI contract tests
./z.py install pctl            # optimized output/bin/pctl
./z.py test test_pctl_package  # installed CLI and embedded assets on loopback
```

`./z.py build rinne` builds [rinne](pctl/web/Cargo.toml), the library that
serves the Pain Web console. `rules_rust` and `crate_universe` read the
[Cargo workspace](pctl/Cargo.toml) and [Cargo.lock](pctl/Cargo.lock). Keep
each package version in its own manifest. Update the workspace lockfile with
Cargo when changing dependencies or package versions. The core version lives
in [pain-core.json](src/pain-core.json). Use `pctl --json version` to check all
three versions. Set `DESTDIR` to stage either package outside `output/`, for
example `DESTDIR=/tmp/pain-stage ./z.py install pctl` installs `/tmp/pain-stage/bin/pctl`.

## Deployment

Use matching pctl and core packages (management API 4). Pain-defined gflags now
use `pain_<module>_<name>`, for example `--pain_asura_log_level=info`. Update
manual launch scripts too. Third-party flags keep their original names.
Create clusters with Rinne or `pctl cluster create` to generate the required
schema 2 configuration.

After `./z.py install`, start `./output/bin/pctl web start --open` and use the
printed URL. The console uses your browser’s preferred language when available
and falls back to English. Choose **English** or **简体中文** in the header to
save a preference in this browser.

By default, pctl finds clusters in `~/deployment/pain/clusters/` across all
checkouts. Open **System information** in the header to see the active
**Data directory**. To use a different directory, set `PCTL_HOME` before
starting the console or pass `--home` to pctl.

Choose **Create cluster** and follow the two steps.

1. Add machines by private IPv4 address or hostname and select the installed
   core or choose **Import package** to load a local archive, an HTTP(S) URL,
   or an absolute path on an SSH host. Start the console
   only on the manager, for example `node01`. Mark it as local and add
   `node02` and `node03` as remote machines. The manager resolves hostnames
   and saves their IPv4 addresses.
2. Choose a template, then open the Yama (RS), Asura (MS) and Oni (CS) tabs
   in turn. Each tab shows machines, ports and searchable role settings. The
   default on one machine is 1 RS, 3 MS and 1 CS. Changes to a setting apply to
   all instances of that role, including future additions. **Save as template**
   records counts in machine order and all role values for reuse with new
   addresses and ports.

Save the configuration, review the endpoints, then choose **Deploy and start**.
The manager starts an agent on each remote machine over passwordless SSH
and reuses it for all clusters managed from the same Rinne address. An agent
serves local node operations. Opening its root URL redirects the browser to
the manager with HTTP 302. API requests never redirect. Keep the manager's
private IP and port stable. The targets need a compatible Linux runtime and
network access between service ports.

Rinne compares agent binaries by SHA-256, even when version numbers match.
Before upgrading, review the affected machines and any stopped legacy deployments
that reserve the requested ports. Approval restarts the agent services and
continues the original operation. The agent keeps the previous binary, settings
and archived directories under `backups/`. The upgrade leaves core processes
running. See [agent upgrades](docs/cn/deployment.md#升级远程-pctl) for CLI
confirmation and recovery.

**View details** opens the latest operation's steps, timings and diagnostics.
**Events** shows up to 500 recent events per cluster, including configuration
changes, lifecycle operations and observed health changes. Filter by level,
instance or text. Click a row to inspect the recorded details.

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

`./z.py install` builds both components in `opt` mode. Builds and tests
default to `dbg`. Reinstalling does not change a cluster's pinned binaries.

### Pools and expansion

Before starting Asura and Oni, pctl registers their roles and listen addresses
with Yama. Both types of server send heartbeats directly to Yama.
Deployment finishes after their first heartbeats and cluster initialization.
The cluster starts with zero pools. Choose **Create pool** to create a path
namespace. The default is 12 independent Raft groups with three replicas each.
The console shows each member's heartbeat, replica count and leader count.
**View partitions** shows ranges, peers and the elected leader of each group.

Choose **Scale out** on an initialized cluster to add MS or CS instances on
existing or new machines. Only the new instances start. Existing pools retain
their placements. The equivalent CLI uses target totals, for example
`pctl cluster scale dev --asuras 4 --onis 2`.

**Access and data** — By default the console listens on a private IPv4 address
on port 8080, falling back to loopback. There is no login. Anyone who can
reach a pctl API can deploy executables, read logs, control processes and
delete clusters. Use a trusted network or specify `--listen 127.0.0.1:8080`
for local use. Set the service IP in the machine list separately. Stopping an
Oni instance loses its in-memory data.

**Yama keeps cluster state in memory.** When Yama restarts, pctl registers
the configured members again. The cluster starts without pools. Creating a
pool with the same name creates new Raft groups and cannot recover old data.

### CLI and automation

The console calls `pctl --json`. The same operations are available to scripts
and to agents using the [pain-pctl skill](.agents/skills/pain-pctl/SKILL.md).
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
pctl --json cluster events dev
pctl instance logs asura-2 --cluster dev --tail 80
pctl instance restart asura-2 --cluster dev
pctl web status
```

Pool creation waits for all partitions to become ready. For a single-MS test
cluster, pass `--replicas 1`. To choose initial range boundaries, repeat
`--split-key` in increasing order. Retrying with the same name and settings
reuses the placement plan. See [cluster and pool design](docs/cn/cluster-and-pools.md).

Clusters have separate ports and working directories under
`${PCTL_HOME:-$HOME/deployment/pain}/clusters`. `pctl web stop` only stops
the console. Install the management package with `./z.py install pctl` or the
core with `./z.py install core`. Each cluster keeps the core binaries from its first
deployment. See the [deployment guide](docs/cn/deployment.md) for configuration,
version compatibility, stop and delete confirmations, and recovery.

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

### Pool setup and SDK demo

The demo uses the `streams` pool created in the [CLI walkthrough](#cli-and-automation).
The first command after the build creates a stream and calls `Append`. The
second opens the same path read-only. Parent paths need no separate creation.
The SDK accepts a Yama endpoint or a discovery URI
such as `file:///path/to/yama.servers` or `consul://pain-dev-yama`.

```bash
./z.py build pain_demo
PCTL_CLUSTER=dev bash scripts/test_pain_demo.sh --pain_demo_pool streams --pain_demo_path /db/t042/wal
PCTL_CLUSTER=dev bash scripts/test_pain_demo.sh --pain_demo_pool streams --pain_demo_path /db/t042/wal --pain_demo_create=false
```

One `FileSystem` connects to one cluster. Use `fs->create_pool("streams", &pool)`
to create a pool and wait for its partitions to become ready. The example
below uses `fs->open_pool("streams", &pool)` to open the existing pool. Each
pool has its own paths. Chunk writes are still under
development, so a successful call does not yet indicate durable storage.

### C++ Integration Example

Use the Yama address shown as **Endpoint** in the console or as `data.endpoint`
in `pctl --json cluster show dev`. Replace the example address below with it.

```c++
#include <gflags/gflags.h>
#include <pain/base/plog.h>
#include <pain/base/scope_exit.h>
#include <pain/base/tracer.h>
#include <pain/pain.h>
#include <memory>
#include <spdlog/spdlog.h>

DEFINE_string(pain_demo_filesystem, "127.0.0.1:8201", "Yama address");

int main(int argc, char* argv[]) {
    gflags::ParseCommandLineFlags(&argc, &argv, true);
    spdlog::set_level(spdlog::level::debug);
    pain::init_tracer("pain_demo");
    SCOPE_EXIT {
        PLOG_WARN(("desc", "pain_demo exit"));
        pain::cleanup_tracer();
    };

    pain::FileSystem* fs = nullptr;
    auto status = pain::FileSystem::create(FLAGS_pain_demo_filesystem.c_str(), &fs);
    if (!status.ok()) {
        std::cerr << "create filesystem failed: " << status.error_str() << std::endl;
        return 1;
    }
    std::unique_ptr<pain::FileSystem> fs_guard(fs);
    pain::Pool* pool = nullptr;
    status = fs->open_pool("streams", &pool);
    if (!status.ok()) {
        std::cerr << "open pool failed: " << status.error_str() << std::endl;
        return 1;
    }
    std::unique_ptr<pain::Pool> pool_guard(pool);
    pain::FileStream* file = nullptr;
    status = pool->open("/hello.txt", O_CREAT | O_WRONLY, &file);
    if (!status.ok()) {
        std::cerr << "open file failed: " << status.error_str() << std::endl;
        return 1;
    }
    std::unique_ptr<pain::FileStream> file_guard(file);
    pain::proto::FileService::Stub stub(file);
    pain::Controller cntl;
    pain::proto::AppendRequest request;
    pain::proto::AppendResponse response;
    cntl.request_attachment().append("hello world");
    stub.Append(&cntl, &request, &response, nullptr);
    if (cntl.Failed()) {
        file->close();
        std::cerr << "append failed: " << cntl.ErrorText() << std::endl;
        return 1;
    }
    std::cout << "append success, offset: " << response.offset() << std::endl;
    file->close();
    return 0;
}
```

## Contributing

We welcome contributions from the community. Please refer to our [Contributing Guidelines](docs/en/contributing.md) for detailed information on how to participate in the project development.

## License

This project is licensed under the terms specified in the LICENSE file.

## Support

For technical support and community discussions, please refer to the project's GitHub Issues and Discussions sections.
