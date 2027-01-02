---
illustration: deployment.svg
description: 用 Rinne 或 pctl 部署和扩容。
---

# 使用 pctl 部署和管理 Pain

在管理机上启动 Rinne 控制台，即可管理多个 Linux 集群。下图是单机默认配置。命令行部署见[快速开始](quickstart.md)。

![单机默认部署一个 Yama、三个 Asura 和一个 Oni，Yama 主动探测 Asura 和 Oni](../images/cluster-topology.svg)

## 第一次部署

按 [README](../../README.md#system-requirements) 安装依赖，在仓库根目录启动本机控制台。

```bash
./z.py install
export PATH="$PWD/output/bin:$PATH"
pctl web start --listen 127.0.0.1:8080
```

```output
Pain Console  http://127.0.0.1:8080
```

在本机浏览器打开输出中的地址。只有一个集群时，Rinne 直接打开该集群。已部署的集群默认进入 **概览**，草稿进入配置页。没有集群或有多个集群时，首页显示 **集群管理**（`#/`）。

**概览** 显示机器数、运行进程数、在线成员和就绪 Pool。点击机器 IP 查看[整机资源](#整机资源)和本集群在该机上的角色、进程状态、PID、运行时长及成员心跳。**全部机器** 按机器汇总已部署集群。集群性能和容量图仍标有 **示例数据**，不能用于判断集群负载。

**控制台没有登录验证**，请只在受信网络开放。以下四步截图来自同一次单机部署，点击可查看原图。

### 1. 添加本机

点击 **创建集群**，名称填 `dev`。将 **远程机器列表** 留空，勾选 **使用本机**，地址填 `127.0.0.1`，保留默认安装包，点击 **准备机器并继续**。本机的 pctl daemon 就绪后会自动进入角色配置。

[![Rinne 创建集群，dev 的机器列表只有本机 127.0.0.1][machine]][machine]

[machine]: ../images/rinne/cn/machine.png

### 2. 确认角色

保留 **均衡部署**，核对 1 个 Yama、3 个 Asura 和 1 个 Oni。端口留空即可自动分配。点击 **保存配置**。

[![角色配置页选中 Asura，数量为 3，三个端口均自动分配][roles]][roles]

[roles]: ../images/rinne/cn/roles.png

### 3. 部署并启动

`dev` 显示 **待部署** 时，点击右侧的 **部署并启动**。关闭浏览器不会取消部署。

[![dev 的待部署状态和右侧的部署并启动按钮][draft-head]][draft-head]

[draft-head]: ../images/rinne/cn/draft-head.png

在 **概览** 确认运行进程数为 5/5。打开 **角色实例**，点击实例名查看日志和启动参数。Asura 和 Oni 的详情还会显示成员状态和上次心跳时间。心跳离线时，进程表会直接标出异常。

[![dev 的 5 个进程都在运行，进程表下方可以创建 Pool][running]][running]

[running]: ../images/rinne/cn/running.png

### 4. 创建第一个 Pool

在 **Pool** 页面或进程表下方点击 **创建 Pool**，[填写名称](pools.md#在-rinne-中创建) `streams`，保留每片 3 个副本。等状态变为 **已就绪**，点击 **查看分片**，再[复制接入地址](pools.md#交给客户端使用)。

[![streams 已就绪，共 12 个分片，每片 3 个副本，右侧可查看分片][pools]][pools]

[pools]: ../images/rinne/cn/pools.png

<details markdown="1">
<summary>控制台语言、管理目录和异常恢复</summary>

用 `pctl web status` 查看控制台地址，`pctl web stop` 停止控制台。启动时添加 `--open` 可用 `xdg-open` 打开浏览器。首次访问时按浏览器偏好显示简体中文或英文，之后可在顶部切换语言，集群和筛选条件会保留。

`pctl` 和 Rinne 默认共用 `~/deployment/pain/pctl.sqlite3`。如需 MySQL 或 PostgreSQL，首次使用前先[配置管理数据库](#管理数据库)。点击右上角的 **系统信息** 可查看 **数据目录**。首次启动 daemon 前可用 `PCTL_HOME` 或 `--home` 指定管理目录，登记后始终使用该目录。

Web 和 daemon 各自保存设置、PID 和启动日志。若运行中丢失 PID 文件，用原账号、程序路径和工作目录执行对应的 `status` 命令。管理工具通过 Linux 进程信息核对可执行文件、工作目录、启动参数和 `PCTL_HOME`，只允许停止唯一匹配的进程。设置文件也丢失时，状态会显示 PID 和警告。先停止对应服务，恢复原设置后再启动。

</details>

**访问范围**　控制台默认监听系统路由选出的本机私有 IPv4 地址的 8080 端口，无法选出私有地址时回退到 `127.0.0.1`。使用明文 HTTP，未启用认证或鉴权。管理端可以获取和部署可执行程序、读取日志、启停进程、删除集群。工作节点的接口也能在本机安装程序和控制进程。请仅在受信网络开放端口。

控制台、daemon 和核心进程独立运行。切换控制台地址前先执行 `pctl web stop`。已有集群继续运行，远程机器的归属保持不变。

**数据保留**　保留每个 Yama 副本的整个 `data/yama-<cluster_id>/` 目录，其中包含 RocksDB 数据、Raft 日志、选举元数据和快照。目录缺失时请恢复原目录及配套的 Asura 数据。旧版单条记录的 RocksDB 目录不能直接用于新版本。重启后等待新心跳与选主，再按原路径访问文件。

Oni 默认使用 `memory://`，停止或重启会丢失内存数据。选择 `local://data` 时，Oni 重启会校验副本所属的集群、Oni 编号和完整 ChunkID，按已封存状态恢复副本。删除集群会清除配置、可执行文件、日志和数据。

## 部署包、机器和模板

### 准备部署包

[发布流程](../../.github/workflows/release.yml) 在 GitHub Release 发布时构建 Linux x86_64 的 `relwithdbg` 核心，用 `pctl package import` 验证压缩包并核对 SHA-256，再向该 Release 添加 `pain-core-linux-x86_64.tar.gz` 和同名的 `.sha256` 校验文件。可在 **导入部署包 → URL** 粘贴该 Release 的部署包下载地址。

在兼容的 Linux x86_64 环境中可用相同步骤在本地出包。

```bash
./z.py install core
scripts/package_core.sh
(cd output && sha256sum --check pain-core-linux-x86_64.tar.gz.sha256)
```

支持 `.tar.gz` 和 `.tgz`，压缩后不超过 1 GiB，解压后不超过 3 GiB。`pain-core.json`、`yama`、`asura`、`oni` 和 `sad` 须在同一目录，四个程序须保留可执行权限。管理端检查文件、路径和 `management_api = 9`，按压缩包的 SHA-256 去重。导入只保存文件，部署时才执行。管理端可以只安装 pctl。

| 导入来源 | 读取方式 |
| --- | --- |
| 本地文件 | 在浏览器中选择或拖入压缩包 |
| URL | 管理机用 `curl` 访问 HTTP 或 HTTPS 下载地址，支持重定向。地址中不能包含用户名或密码 |
| 远程主机 | 管理机通过免密 SSH 从主机名或 SSH 配置别名读取绝对路径，远端无需安装 pctl |

以下命令可独立使用。请只导入可信来源的包。

```bash
pctl --json package import --name pain-core.tar.gz < output/pain-core-linux-x86_64.tar.gz
# TAG 设为已发布的版本标签
pctl --json package import --url "https://github.com/paticcaa/pain/releases/download/$TAG/pain-core-linux-x86_64.tar.gz"
pctl --json package import --host build-host --path /srv/releases/pain-core.tar.gz
pctl --json package list
```

创建或编辑草稿时用 `--package <ID>` 指定包，`--package default` 切回管理端的默认安装包。首次部署固定程序副本，后续启动和扩容沿用该副本。

### 管理 daemon

管理机将 `pctl`、`rinne` 和 `pctl-daemon` 放在同一目录。`pctl web start` 启动独立的 `rinne` 进程。浏览器只连接 Rinne。Rinne 和 `pctl` 各自在进程内调用 `pctl-control`，共用集群配置、操作锁、部署顺序和风险校验。两者都通过 HTTP 直接访问目标机器的 daemon。

```text
浏览器 ──HTTP──▶ rinne ─┐
                        ├─ pctl-control（进程内）──HTTP──▶ 各机 pctl-daemon ──▶ 本机 Pain 进程
终端或脚本 ────▶ pctl ──┘
```

勾选 **使用本机** 时，准备阶段会启动或复用本机的 `pctl-daemon`。它默认监听 `127.0.0.1` 上的空闲端口，Pain 服务仍使用机器列表里的 IP。只选择远程机器时，管理机可以不运行本机 daemon。部署、启动集群和扩容前都会重新检查机器。以下命令可独立管理本机 daemon。

```bash
pctl daemon start
pctl --json daemon status
pctl daemon stop
```

**一台机器只运行一个 daemon**，供同一管理端的所有集群复用。每台机器固定一个普通 Linux 部署账号，无需 root。要在管理机上部署 Pain，勾选 **使用本机**。首次启动成功后，账号的本机私有目录 `~/deployment/pain/machine/owner.json` 保存机器 ID、管理端 ID、工作目录和监听地址。这里的 `~` 来自系统账号记录，不受 `HOME` 和 `PCTL_HOME` 影响。停止 daemon 或删除最后一个集群都会保留登记。不要跨机器共享或复制此目录。

运行时，`daemon status` 返回 `role`（`daemon`）、`pid`、`url`、`healthy`、本机接收事件的 `otlp_endpoint` 和两个 ID，停止后仍能查到这两个 ID。

- `machine_id` 标识这台机器。重启、升级和加入其他集群都沿用它。
- `manager_id` 标识所属的管理目录，对应管理机上的 `PCTL_HOME/catalog-id.json`。更换 Web 地址不影响它。

同一个 Linux 网络命名空间内的 daemon 共用一把运行锁。即使换账号或端口，也不能同时启动第二个 daemon。停机后，归属检查依赖原部署账号。遇到冲突时，请核对原账号、目录和地址，恢复缺失的原始登记和设置。旧版按地址和端口安装的 Agent 不支持就地迁移，请在新环境验证。

### 跨机器部署

在 node01 上启动 `pctl web start`。要将它和另外两台机器一起加入集群，在 **创建集群 → 准备机器** 勾选 **使用本机**，在 **远程机器列表** 粘贴 `node02, node03` 或输入 `node[02-03]`。如果管理机只负责管理，可以取消勾选。

列表接受内网 IPv4 和主机名，支持换行、逗号或空格分隔。默认 pctl 端口为 8080。输入时只在管理端展开预览，不解析 DNS，也不连接目标机。

| 输入 | 预览 |
| --- | --- |
| `10.0.0.12-14` | 末段为 12、13、14 的三台机器，使用默认端口 |
| `node[01-03]:8181` | node01、node02、node03 统一使用 8181 |
| `node07, 10.0.0.25:8081` | node07 使用默认端口，后一台使用 8081 |

最多 96 台，包含本机和已有机器。相同地址和端口只保留首次出现的位置。模板按预览顺序分配角色。扩容时原机器的地址和顺序固定。

准备时固定解析出的 IPv4，服务也使用该 IP。各机器的服务端口以及管理机到各 daemon 的端口需要互通。目标机需具备兼容的 Linux 架构、系统库和磁盘空间。默认安装的 `relwithdbg` 核心不依赖 ASan。若自行打包 `debug+asan` 版本，目标机需要匹配的 ASan 运行库。

**准备机器并继续** 会检查列表里的每一台机器，包括还没分配角色的机器。全部就绪后才能配置角色。返回上一步会保留结果。取消向导后，已启动的 daemon 可供后续集群复用。

如果有机器准备失败，可勾选 **仅看异常**。点击机器行内的失败原因（如 **端口被占用**），在浮窗里查看处理建议、复制原始错误。按 Esc 或点击浮窗外部即可关闭。修复后点击 **重试失败项**。

**行为变更**　创建、编辑和复制集群草稿时会再次准备全部目标机，可能通过 SSH 安装或启动远程 Agent。脚本也可以单独准备机器，无需部署包。准备本身不会分配集群号，也不会启动 Yama、Asura 或 Oni。

```bash
pctl --json machine prepare --machine 10.0.0.11 --machine '10.0.0.12-14:8080' --machine 'node[01-03]:8181'
```

`--machine` 可重复，单独的地址表示本机，带端口的地址表示远程 Agent。远程范围须带端口，含方括号的表达式需加引号，避免被 Shell 展开。先校验整批地址、网络和端口。成功时 `data.machines` 按输入顺序返回结果。部分失败时命令以非零状态退出，`error.machines` 中每项的 `ready` 表示是否成功，失败项的 `error` 保留诊断信息，可按 `issue`（如有）识别原因。可只重试失败的地址。每个成功项都包含 `machine_id`。每台机器只登记一个服务 IPv4 地址，后续须沿用原地址、部署方式和 pctl 端口。

端口被占用（`occupied`）时，先核对地址和监听服务。无法确认 daemon 身份（`identity`）、管理端不符（`owner`）或无法复用安装目录（`directory`）时，保留原部署，核对部署账号、管理端和目录。遇到登记冲突（`registered`）时，按原登记信息重试。

管理机按以下规则准备远端。

- 归属于当前管理端且构建一致的 Agent 可直接复用。构建不同时，先核对自动安装目录并请求升级确认。其他管理端的 Agent、独立控制台或无法核实的服务保留原状。
- 如果目标端口拒绝连接，管理机通过 OpenSSH 检查远端账号的 `~/deployment/pain/machine/agent/`。首次安装只复制并启动管理包中的 `pctl-daemon`。已停止的同构建 Agent 会直接启动。该目录也是 Agent 的工作目录。安装无需 root，使用管理机运行 pctl 的账号及其 SSH 配置。首次连接接受新主机公钥，拒绝已变化的主机公钥。
- 需要自动安装或升级时，先确认在 **node01** 上可以通过 `ssh -o BatchMode=yes 10.0.0.12 hostname` 免密登录目标 IP。浏览器不接收密码或私钥。仅查看状态和日志时不会自动安装或升级程序。

下例将 Yama、两个 Asura 和一个 Oni 放在管理端，另一个 Asura 和一个 Oni 放在远程机器。`--place` 指定实例位置，未指定的新实例放在第一台机器。不同机器可使用相同的服务端口。

```bash
pctl cluster create east --machine 10.0.0.11 --machine 10.0.0.12:8080 \
  --asuras 3 --onis 2 --place asura-3=10.0.0.12 --place oni-2=10.0.0.12 \
  --port asura-3=8501
pctl cluster deploy east
pctl --json cluster show east
```

每台机器的 daemon 在自己的 `daemon/settings.json` 中保存监听地址和两个 ID。管理端发起节点操作时携带这两个 ID，Agent 核对后才执行。若地址已分配给另一台机器，管理端拒绝覆盖原登记。ID 仅用于核对归属，接口仍须限制在受信网络。一个 Agent 归属一个管理目录，该目录中的多个集群按部署 ID 分开。Agent 仅提供健康检查和本机节点接口，直接接收核心包、启停实例和读取日志。远端无需安装 `pctl`、Rinne 或 Node.js。

手动启动时，在管理机执行 `pctl --json daemon start`，将 `data.manager_id` 作为下方的 `MANAGER_ID`。把同一管理包的 `pctl-daemon` 复制到远端独立工作目录，在该目录执行以下命令。

```bash
./pctl-daemon --home "$PWD" start --listen 10.0.0.12:8080 --manager-id "$MANAGER_ID"
./pctl-daemon --home "$PWD" --json status
```

检查自动安装的 Agent 时，进入它的安装目录，执行 `./pctl-daemon --home "$PWD" --json status`。将 `status` 换成 `stop` 或 `start` 即可独立启停，重启沿用保存的设置。停止任意一台机器的 daemon 后，Pain 进程继续运行，管理端显示该机的实例状态为 `unknown`，无法读取日志、调整运行参数或直接启停实例。用原目录重启 daemon 后即可重新管理这些进程。删除集群会保留 daemon。

### 升级远程 pctl-daemon

已部署的集群可以在 **机器** 页直接升级。Rinne 通过 HTTP 检查运行中的远程 daemon，标出归属和机器 ID 均匹配、构建与管理机不同的机器。选择 **全部升级** 可批量处理标出的机器。点击 IP 进入详情，再选择 **升级 daemon** 可单独升级一台。

核对弹窗中的机器地址、管理端 ID 和目标构建，再点 **确认升级**。取消会保留原程序。升级会短暂中断该机的进程管理，核心实例继续运行。多集群共用同一个 daemon 时，各集群都会受影响。完成后页面自动刷新，在 **事件** 中可查看结果和备份路径。

管理端只比较同目录下 `pctl-daemon` 和远端 Agent 的 SHA-256。使用 `pctl-daemon --json version` 查看文件版本与摘要。运行中的 daemon 通过 `/health` 的 `X-Pctl-Version` 和 `X-Pctl-Build` 响应头报告实际构建。版本号相同、摘要不同也需要确认升级。

只更新 `pctl` 时，下一次执行 CLI 就会使用新程序。更新 `rinne` 时，等当前操作结束后执行 `pctl web stop` 和 `pctl web start` 加载新版本。两种更新都不会触发 daemon 升级。更换管理机的 `pctl-daemon` 后，使用 `pctl daemon stop` 和 `pctl daemon start` 重启本机 daemon。

准备机器、保存草稿、部署、启动或扩容时，如果发现不同构建，Rinne 会列出管理端 ID、目标构建和受影响的机器。取消会保留原配置和当前表单。确认后，管理端在每台受影响的机器上备份并替换 `pctl-daemon`，重启对应 Agent，再继续原操作。升级本身不重启核心进程，也不替换集群已固定的核心包。

- 只升级归属相符的 Agent。升级不会移动部署目录。已停止的部署仍然预留端口，遇到端口冲突时请核对部署和端口分配。
- 每台机器在安装目录的 `backups/upgrade-*/` 中保留原程序和 `settings.json`。`machine prepare` 在对应机器的 `backup` 字段返回备份路径。部署、启动或扩容时发生的升级也能在集群 **事件** 中查看。单台机器切换失败时尝试恢复该机原有程序、配置和运行状态。已成功升级的机器保留新构建。
- CLI 或 HTTP 返回 `confirmation_required` 且 `error.impact.kind` 为 `upgrade_agents` 时，先核对 `error.impact.agents` 和目标构建。确认后对同一命令追加 `--confirm <error.confirm 的值>`，或在原 HTTP 请求体中添加 `confirm` 字段。确认值只适用于该操作和当次检查到的构建。操作或升级清单变化时须重新核对。

### 操作详情与事件

在集群详情点 **查看详情** 跟踪当前操作，或点 **操作历史** 查看以往的部署、扩容、启动、停止和重启。每次尝试有独立的 `operation_id`。点 **复制操作 ID** 可在 CLI 中查询同一次尝试。详情显示当时的配置版本、各步骤的结果和耗时。启动失败时若能读取标准输出，管理库保留当次 `stdout.log` 末尾最多 40 行、8 KiB。重试会产生新记录，原记录保留到删除集群。

| 查询 | CLI | HTTP GET |
| --- | --- | --- |
| 最近的操作 | `pctl --json cluster operations dev --limit 10` | `/api/v1/clusters/dev/operations?limit=10` |
| 更早的操作 | `pctl --json cluster operations dev --cursor "$next_cursor"` | `/api/v1/clusters/dev/operations?cursor={next_cursor}` |
| 单次详情 | `pctl --json cluster operation dev "$operation_id"` | `/api/v1/clusters/dev/operations/{operation_id}` |

`data.operations` 按开始时间和操作 ID 倒序排列。每页默认 25 条，可选 1 到 100 条。把 `data.next_cursor` 原样传给下一页，为 `null` 时已读完。游标只适用于同一部署。点击关联事件也可直接查看该次操作。事件丢失或过期时仍可按 ID 查询详情。

如果操作中断，先用 `pctl --json cluster show dev` 核实各机的进程、成员心跳和 Pool 状态。管理端取得部署锁后才会将遗留的操作和未完成步骤标为 `interrupted`。已下发的命令可能生效。管理端不会自动重放。排除故障后，首次部署未完成可重试 `pctl cluster deploy dev`。扩容已提交的目标布局会保留，用 `pctl cluster start dev` 可启动缺失实例，已运行的实例保持原 PID。

在 **事件** 里把级别切到 **完成**。最新记录在上方，能看到 `dev` 部署完成和 `streams` 创建成功。

[![事件列表按完成筛选，从下到上依次是创建配置、启动服务、初始化集群、部署完成和建池][events]][events]

[events]: ../images/rinne/cn/events.png

Rinne 首次显示最新的 50 条事件。级别、实例和来源筛选覆盖整个保留期。打开 **更多筛选** 可以精确匹配事件类型和对象，或按管理机接收时间查询。输入时间使用浏览器本地时区，包含开始时间，不含结束时间。表格显示事件发生时间。关键词只搜索已加载的记录。

点击 **加载更早的事件** 每次再读最多 50 条。浏览历史时，点击 **查看新事件** 回到最新记录。指定结束时间后，页面停止追踪新事件。如果查询过期或同名集群重建，点击 **重新查询** 查看当前保留的记录。点击事件可打开对应操作的步骤和输出，或查看事件来源、接收时间等详情。

查询集群状态时，pctl 记录进程健康变化。两次查询之间的短暂进程故障可能无法捕获。

### 整机资源

打开 **机器** 查看 CPU、内存、磁盘 I/O 和网络收发。点击 IP 查看采样时间、读写和收发明细及趋势。指标覆盖整台机器，包括其他集群和其他应用。无需启用 `--monitoring` 或部署 Prometheus。

每台机器的 `pctl-daemon` 每 3 秒采样一次。CPU 使用率按两次采样间的忙碌时间计算，空闲时间和 I/O 等待不计入。内存使用率为 `1 − MemAvailable / MemTotal`。磁盘统计整盘读写字节速率，排除分区和软件叠加设备。网络统计非回环接口的收发字节速率，桥接、聚合或 VLAN 按底层接口计。卡片主值为两个方向的总速率。

**1 小时**、**24 小时**、**7 天** 的曲线分别显示每分钟、每 15 分钟、每小时的平均值。历史不足时，曲线只展示实际采样时段，使用能覆盖该时段的最细粒度。启动后的前 6 分钟可看到每 3 秒的读数。

历史只保存在该机 daemon 的内存中，关闭浏览器或停止 Rinne 仍会采样。重启 daemon 会清空历史。首次计算速率需要两次采样，缺少有效读数时显示 `—`。

已有部署需更新 Rinne 和[各机的 daemon](#升级远程-pctl-daemon)。打开机器页不会自动升级。若持续无数据，检查该机 daemon 的运行状态，以及部署账号能否读取 `/proc` 和 `/sys`。

### 节点事件采集

运行 `pctl web start` 后，Rinne 在后台每秒主动拉取一次节点事件。关闭浏览器不影响采集。管理机和远程机器使用相同的 daemon 接口。纯远程部署无需在管理机启动 daemon，也无需从节点反向连接管理机。

用 `pctl --json cluster events dev --source yama` 查询成员心跳变化。Yama 每次当选 Leader 后以各成员的首次有效心跳为基线。Asura 或 Oni 心跳超时会产生一条 `pain.member.offline`（警告），恢复后产生一条 `pain.member.online`（完成）。即使无人查询集群状态，Yama 也会持续检测。正常心跳和单次 I/O 成败都不产生事件。

Rinne 只拉取部署了 Yama 的机器。Yama 先写 `yama.log`，再由 OTel 后台线程通过 OTLP/HTTP 批量发送到同机 daemon 的回环地址。关闭追踪不影响发送。接收端不可用时可能丢失事件。可直接查看 Yama 实例目录中的日志，或在 daemon 恢复后运行 `pctl instance logs yama-1 --cluster dev`。每条事件的 `attributes` 包含角色、成员编号和地址。受管成员还可按 `--instance oni-1` 等实例名筛选。

恢复事件携带处理该次心跳的 `trace_id` 和 `span_id`。启用追踪后，可用 `trace_id` 在 Jaeger 中找到对应的 `Heartbeat`，再用 `span_id` 核对。后台检查产生的超时事件没有关联的请求。

`pctl web stop` 暂停拉取和定期清理。CLI 仍可直接查询管理库。每台机器上的 daemon 为所有部署合计保留最多 1024 条待取事件。队满后拒收新事件，daemon 重启会清空队列。Rinne 重启后会取走队列中仍保留的记录。排障时查看节点的 `daemon/stdout.log` 和管理机的 `web/stdout.log`。若 daemon 重启时原 OTLP 端口被占用，已运行的 Yama 在下次启动时获取新地址。

### 查询事件

在管理机运行以下命令。查询只读管理库，无需启动 Web、各机 daemon 或 Yama。后两条命令中的变量取自上一次成功响应的 `data`，仅在相应值非空时使用。

```bash
pctl --json cluster events dev --since 24h --level error --limit 50
pctl --json cluster events dev --cursor "$next_cursor"
pctl --json cluster events dev --after "$checkpoint"
```

`GET /api/v1/clusters/dev/events` 使用相同参数，去掉开头的 `--`。例如 `?since=24h&level=error&limit=50`。

| 参数 | 用法 |
| --- | --- |
| `--since`、`--until` | 按管理机接收时间 `received_ms` 查询，包含起点、不含终点。两者支持 Unix 毫秒值，起点也接受 `30m`、`24h`、`7d` 等正整数时长。默认查询整个保留期 |
| `--level`、`--source`、`--instance`、`--kind`、`--object` | 各条件须同时精确匹配。级别为 `info`、`success`、`warning` 或 `error`。管理事件的来源是 `pctl`。用 `--kind finish` 查看操作结果 |
| `--limit` | 每页 1 到 500 条，默认 100 条。`data.events` 按事件号从大到小排列 |
| `--cursor` | 翻到下一页，沿用本轮起始时的事件号上界、时间范围、筛选和页大小 |
| `--after` | 从上一轮的编号上界之后查询。沿用筛选和页大小，包含翻页期间新增的记录 |

先核对退出码、`api_version` 为 2 和 `ok` 为 `true`。逐页处理 `data.events`，直到 `next_cursor` 为 `null`。仅最后一页返回可保存的 `checkpoint`，没有命中也会推进。指定 `--until` 的查询不生成检查点。续读时单独传 `--cursor` 或 `--after`，不要再传其他筛选或页大小。

需要边浏览历史边接收新事件时，未指定结束时间的多页查询在首页另有 `head_checkpoint`。用它单独传给 `--after` 可读取本轮开始后新增的事件。原有历史仍按 `next_cursor` 继续读取。需要完整处理历史的工具应在读完末页后保存 `checkpoint`。

事件的 `id` 是十进制字符串，按 `(deployment_id, id)` 去重。`time_ms` 是事件发生时间，`object` 是受影响对象，`instance` 是相关实例。`attributes` 保存动作、步骤等字段，`error` 只保留错误码。用 `operation_id` 查询对应操作的完整诊断。

`from_ms` 和 `until_ms` 给出实际时间范围，未指定终点时 `until_ms` 为 `null`。`history_limited` 为 `true` 表示请求范围有一部分已超出保留期。同名重建或本轮起始时刻已过期时返回 `cursor_expired`（HTTP 410）。记录缺口后按时间重新查询。事件可能丢失，请用 `cluster show` 核实当前状态，结合服务日志排障。

### 复用部署模板

**均衡部署** 把 Yama 放在第一台，在实例上限内为每台分配 Asura 和 Oni，并尽量满足三副本的 Asura 数量。**单机体验** 在第一台分配 1 Yama、1 Asura、1 Oni，建池时请选单副本。

在 **角色参数** 中按名称或 gflag 搜索。参数旁显示默认值或模板值。修改只覆盖当前集群的这个角色，点击 **恢复默认** 可撤销该项覆盖。一个角色的全部实例共用这组参数，扩容时新增实例也会使用它。心跳间隔和超时都在 Yama 上配置。间隔必须为正且小于超时。pctl 根据部署配置和注册结果生成监听地址、集群号、节点编号和 HTTP 追踪开关。

**另存为模板** 会记录各角色的参数值和每台机器的实例数。套用模板按机器顺序分配实例，重新分配端口。模板不绑定 IP 或部署包，机器不足时不可选。切换模板会替换当前表单中的角色配置。集群保存模板参数的快照，删除原模板不影响已有配置。自定义模板由同一管理目录下的控制台共享。

命令行中，`template list` 返回已保存的模板和各角色的 `flag_specs`。创建或编辑草稿时，`--template-flags` 接收模板的 `flags`，`--flags` 指定集群的角色覆盖值。两者使用相同的 JSON 格式，参数值均为字符串。编辑时省略某个选项会保留其原值，传入 `'{}'` 会清空对应部分。

```bash
defaults='{"asura":{"pain_asura_log_level":"warn","pain_asura_raft_snapshot_interval_s":"60"}}'
pctl template create quiet --roles '[{"yama":1,"asura":3,"oni":1}]' --flags "$defaults"
pctl --json template list
pctl cluster create lab --template-flags "$defaults" --flags '{"asura":{"pain_asura_log_level":"info"}}'
pctl --json cluster show lab
```

### 修改运行时配置

在 **进程管理** 打开 `asura-1` 行的更多操作菜单，选择 **运行时配置**。临时排查时，把 `pain_asura_log_level` 改为 `debug`，保留 **持久化到此实例** 未勾选，点击 **应用修改**。

[![asura-1 的日志级别原为 info，新值选 debug，持久化未勾选][settings]][settings]

[settings]: ../images/rinne/cn/settings.png

| 操作 | 生效范围 |
| --- | --- |
| 直接点击 **应用修改** | 立即作用于当前进程，保留原来的下次启动值。 |
| 勾选 **持久化到此实例** 后应用 | 立即生效，并保存为该实例的重启覆盖值。同角色的其他实例、模板和后续扩容均不受影响。 |
| 点击 **恢复角色值** 后应用 | 恢复角色值，有持久化覆盖时一并清除。 |

用 `pctl --json instance flags asura-1 --cluster dev` 查看参数。日志级别和 brpc 的 `enable_rpcz`、`log_connected`、`log_connection_close` 可在线调整，以 `reloadable` 为准。

在命令行临时修改时，只有 `value` 变为 `debug`，下次启动仍用 `info`。

```bash
pctl instance flags asura-1 --cluster dev --set pain_asura_log_level=debug
```

```output
      "role_value": "info",
      "startup": "info",
      "value": "debug"
```

需要重启后继续使用 `warn` 时，加上 `--persist`，核对 `startup` 和 `value`。

```bash
pctl instance flags asura-1 --cluster dev --set pain_asura_log_level=warn --persist
```

```output
      "role_value": "info",
      "startup": "warn",
      "value": "warn"
```

将角色值配合 `--persist` 提交即可清除该参数的实例覆盖。脚本可同时传入读取时的 `--pid` 和 `--expected`，防止覆盖其他人的修改。pctl 在实例所在机器核验进程身份、更新参数并回读确认。保存失败时会尝试恢复修改前的运行值。操作结果可在 **事件** 中查看。

## 在线扩容

### 在本机增加两个实例

先确认 `dev` 已初始化，5 个进程都在运行。

```bash
pctl cluster list
```

```output-table
CLUSTER                  STATE          RUNNING      YAMA
dev                      running        5/5          127.0.0.1:8201
```

在 **进程管理** 点击 **扩容**，保留本机，点击 **准备机器并继续**。在 Asura 和 Oni 页签各勾选本机，**新增**都填 `1`。核对总数后点击 **添加并启动**。

[![dev 扩容时 Asura 和 Oni 各新增 1 个，扩容后有 1 个 Yama、4 个 Asura、2 个 Oni][scale]][scale]

[scale]: ../images/rinne/cn/scale.png

也可以用命令行完成同一次扩容。`--asuras` 和 `--onis` 填**扩容后的总数**。完成后应看到 `7/7`。

```bash
pctl cluster scale dev --asuras 4 --onis 2
pctl cluster list
```

```output-table
CLUSTER                  STATE          RUNNING      YAMA
dev                      running        7/7          127.0.0.1:8201
```

### 增加一台远程机器

下例给上面的 east 集群追加第三台机器并各增加一个 Asura、Oni。新增机器时按原顺序传入完整机器列表。只用原有机器时可省略 `--machine`。

```bash
pctl cluster scale east --machine 10.0.0.11 --machine 10.0.0.12:8080 \
  --machine 10.0.0.13:8080 --asuras 4 --onis 3 \
  --place asura-4=10.0.0.13 --place oni-3=10.0.0.13 --port oni-3=8601
pctl --json cluster show east
```

pctl 检查端口和远程机器，保存新增配置，向 Yama 注册新成员，仅启动新增进程并等待心跳。已有实例保持原地址和运行状态，已有 Pool 的分片不会自动迁移。新建 Pool 时可使用新增 Asura。若保存后启动失败，先检查 `cluster show` 的步骤和错误，修复后用 `cluster start` 补齐部署，无需重复扩容。该命令会启动配置中的所有已停实例。

## 从命令行操作

从零部署见[快速开始](quickstart.md)。已有 `dev` 时，先检查初始化状态和 Pool 数量。这里已经创建了 `streams`。

```bash
pctl cluster show dev
```

```output
dev   running   127.0.0.1:8201
Cluster 1   initialized=true   pools=1
```

| 要做什么 | 命令 |
| --- | --- |
| 列出 Pool | `pctl pool list --cluster dev` |
| [核对 Leader](pools.md#检查是否就绪) | `pctl pool show streams --cluster dev` |
| 列出实例 | `pctl instance list --cluster dev` |
| 查看服务日志 | `pctl instance logs asura-2 --cluster dev --tail 80` |
| 查看启动输出 | `pctl instance logs asura-2 --cluster dev --source stdout` |
| 停止一个实例 | `pctl instance stop asura-2 --cluster dev` |
| 启动一个实例 | `pctl instance start asura-2 --cluster dev` |
| 重启一个实例 | `pctl instance restart asura-2 --cluster dev` |

<details markdown="1">
<summary>配置、端口和日志的取值规则</summary>

| 操作 | 规则 |
| --- | --- |
| 创建、编辑 | 名称为 1 至 48 个 ASCII 字母、数字、下划线或短横线，以字母或数字开头。只能编辑尚未安装核心程序的配置。 |
| 高级配置 | `--machine` 指定本机地址或远程机器及其 pctl 端口，可重复使用。`--yamas` 可选 1、3 或 5，默认为 1。`--asuras` 为 1 到 31，默认三副本 Pool 需要至少 3 个在线 Asura。`--onis` 为 1 到 64。`--tracing true` 启用本机 OTLP 追踪。 |
| 端口 | 自动分配从 Yama 8201、Asura 8001、Oni 8101 开始。可重复传入 `--port asura-1=8501`。指定 0 可重新自动分配。已保存的草稿和已停止的集群也预留端口。其他应用仍可占用端口，因此部署前会重新检查。 |
| 复制 | `pctl cluster copy dev test` 生成待部署配置，保留机器、角色分配、模板参数、角色覆盖值、部署包选择和追踪选项，重新分配端口。新集群不会继承源集群的实例覆盖值、数据、日志或核心副本。 |
| 部署和恢复 | `cluster deploy` 可重复执行。Yama 选出 Leader 后，重启的 Asura 就能按原方案恢复分片。`cluster start` 启动已部署的实例。Yama 从原目录恢复成员、盘号和 Pool，重新收集心跳。程序不会自动重启异常退出的进程。 |
| 日志 | `--source service` 是默认服务日志，`--source stdout` 包含启动时的标准输出和错误。默认读取 200 行，最多 2000 行或 512 KiB。 |

</details>

### 用 pctl 部署三个 Yama 副本

在 Rinne 的 **Yama** 页签勾选机器并填写每台的数量。集群可以有 1、3 或 5 个 Yama，默认 1 个。三副本需要至少两个副本互通，五副本需要至少三个。要容忍整机故障，请把各副本放在不同机器上。Yama 副本数与 Pool 的 Asura 副本数相互独立。

下面的命令将三个 Yama 分别放在三台机器上。每台机器还运行一个 Asura，第一台同时运行一个 Oni。

```bash
pctl cluster create ha --yamas 3 \
    --machine 10.0.0.11 --machine 10.0.0.12:8080 --machine 10.0.0.13:8080 \
    --place asura-2=10.0.0.12 --place asura-3=10.0.0.13
pctl cluster deploy ha
pctl --json cluster show ha
```

CLI 按机器顺序轮流放置新建的 Yama。可用 `--place yama-2=10.0.0.12` 和 `--port yama-2=9202` 指定地址和端口。本机测试可省略所有 `--machine` 和 `--place`。部署后 Yama 成员固定，`cluster scale` 只能增加 Asura 和 Oni。

pctl 先启动所有 Yama，等选出 Leader 后再注册其他节点。`data.endpoint` 是客户端使用的固定地址，多副本时为 `list://IP:端口,IP:端口,...`。`data.yama_leader` 是本次查询成功的 Leader 地址，无法查询时为 `null`。切主期间可能短暂无法查询路由。新 Leader 收齐心跳后，检查 `pools[].ready` 确认恢复。

单独重启副本可用 `pctl instance restart yama-2 --cluster ha`。先查看多数派风险，再按提示确认。逐台恢复时，少数派可先启动进程，选出 Leader 后才提供服务。

### 复制集群配置

从默认的五进程 `dev` 复制一份配置给 `test`，将 Oni 增加到两个。新集群使用独立的端口和数据目录。

```bash
pctl cluster copy dev test
pctl cluster edit test --asuras 3 --onis 2 --port asura-1=8501
pctl cluster deploy test
pctl cluster list
```

```output-table
CLUSTER                  STATE          RUNNING      YAMA
dev                      running        5/5          127.0.0.1:8201
test                     running        6/6          127.0.0.1:8202
```

### 注册 Oni 和批量加盘

`add-oni` 在 Yama 注册外部 Oni，可用 `--disks` 同时登记初始盘号。省略时只注册节点。将返回的 `data.node.id` 赋给 `oni_id`，启动外部 Oni 后再执行 `add-disk`。受管 Oni 可从 `cluster show` 查编号，直接使用第二条命令。`pctl add-disk` 的 `--oni` 接受数字编号，实例名 `oni-1` 用于进程管理。

```bash
pctl --json add-oni 10.0.0.11:8101 --cluster dev --host host01 --rack rack01 --region east --zone a --disks 0,2,5
```

```bash
pctl --json add-disk --cluster dev --oni "$oni_id" --index 0,2,5
```

等待下一次心跳。下面是给本机受管 Oni（`oni_id=1`）加盘后的实际结果，`registered` 和 `reported` 应一致。

```bash
pctl cluster show dev
```

```output
Oni 1   127.0.0.1:8101   registered=[0,2,5]   reported=[0,2,5]
```

`--host` 标识主机。`--rack`（机架）、`--region`（地域）和 `--zone`（可用区）均可省略，未填表示未知。同一集群内，相同主机名的 Oni 须使用一致的位置标签。可用 `pctl --json cluster show dev` 查看各 Oni 的 `node` 字段。当前只登记位置，暂不参与放置。

盘号在同一 Oni 内唯一，范围 0 到 65535。重复盘号会去重，缺失或越界使整批失败。pctl 先向 Yama 登记盘号，再把盘号发给在线的 Oni。返回的 `node.disks` 是 Yama 的登记，`local_disks` 是 Oni 的本地列表，未调用时为 `null`。两端都可用相同盘号重试。

`cluster show` 的 `registered` 和 `reported` 分别表示已登记和最近心跳中确认的盘号。Oni 当前用内存模拟盘位，重启后重新执行 `add-disk`。此操作不打开或格式化设备，不改变 Chunk 读写。

### 创建 Pool 与恢复副本

每个 Pool 拥有独立的路径空间。名称遵循集群名的字符和长度规则。默认创建 12 个按路径字典序排列的分片，每个分片是一个独立的 Raft 组，每组的 3 个副本分布在不同的 Asura 实例上。没有足够的在线 Asura 时建池会失败。单 Asura 测试环境可以显式选择单副本，该配置无法容忍节点故障。

```bash
# 使用 3 个连续范围，边界分别是 /db/t100/ 和 /db/t200/
pctl pool create tables --cluster dev --split-key /db/t100/ --split-key /db/t200/
# 单副本测试池
pctl pool create scratch --cluster dev --replicas 1
```

```output
tables   2   ready=true   partitions=3   replicas=3
scratch   3   ready=true   partitions=12   replicas=1
```

`--split-key` 可重复指定，要求严格递增。N 个分界键产生 N+1 个左闭右开的分片。边界上的路径属于右侧分片。就绪检查和客户端配置见[管理 Pool](pools.md)。

Yama 先持久化放置方案，再根据心跳响应，通过独立的 `AssignReplicas` RPC 下发缺失的副本。Asura 异步加载副本。后续心跳确认每组都有多数副本运行且恰好一个副本报告 Leader 时，`ready` 为真。创建命令等待就绪，超时后可通过 `pool show` 检查各组的 `peers`、`active_peers` 与 `leader`。使用相同名称和参数重试会复用原方案。同名但副本数或分界键不同会返回冲突。单个进程管理的分片数和 Leader 数可以不同。

### 停止与删除

停止 Asura 前，pctl 逐个检查该 Asura 承载的分片。如果任一分片无法保持多数派，或无法查询 Yama，CLI 会要求确认实例名。停止或重启活动的 Yama 或 Oni 也需要确认实例名。Web 在提交前显示同一条风险提示。即使页面已刷新，CLI 执行时仍会重新检查。

停止整个集群会按逆序停止进程并保留目录。永久删除要求所有受管进程都已退出，并再次输入集群名。**删除会清除该集群在管理端和所有远程机器上的配置、数据和日志。** 已导入的部署包和保存的模板可供其他集群继续使用。

```bash
pctl cluster stop test --confirm test
pctl cluster show test
```

```output
test   stopped   127.0.0.1:8202
```

如需继续使用，执行 `pctl cluster start test`。**只有确认不再需要配置、数据和日志时才执行删除命令。**

```bash
pctl cluster delete test --confirm test
```

## SDK 与 sad

使用匹配的 pctl 和核心包（管理 API 9）。成员启动参数和心跳 RPC 已改变。请一起更新 pctl、Yama、Asura、Oni、sad 和 SDK 客户端。

`sad` 的 JSON 用 `header.status` 返回错误编号，用 `header.message` 提供诊断信息。pctl 根据编号判断错误类别。转发核心调用失败时，`pctl --json` 在 `error.status` 中保留原始编号，`error.code` 表示管理端错误类别。重试条件见 [SDK 概览](sdk/index.md)。

按 [C++ 接入示例](sdk/cpp/index.md)编译运行客户端。接口、参数和句柄管理见 [C++ API 参考](sdk/cpp/api.md)。

客户端需要能够访问 Yama 接入地址及其返回的 Asura 地址。一个 `FileSystem` 可以同时打开多个 Pool。使用 [FileSystem::open_pool](sdk/cpp/api.md#filesystemopen_pool) 访问已有 Pool，需要建池时使用 [FileSystem::create_pool](sdk/cpp/api.md#filesystemcreate_pool)。

### 服务发现和成员注册

Pain 定义的 gflags 统一使用 `pain_<模块名>_<参数名>`。手动启动脚本也需更新，旧参数名不再接受。例如 Asura 使用 `--pain_asura_listen_address`、`--pain_asura_log_level` 和 `--pain_asura_idle_timeout_s`。第三方库参数保留原名。`pctl --json cluster show dev` 的 `data.instances[].args` 显示下次启动参数，包括实例重启覆盖值。查询实时值用 `instance flags`。

管理端把全部 Yama 地址逐行写入集群目录的 `yama.servers`，供 SDK 使用。SDK 支持直接传入 `IP:端口` 或 brpc 服务发现 URI，例如 `file:///absolute/path/yama.servers`。若已有 Consul，可由部署环境将 Yama 地址发布为独立服务，向 SDK 传入 `consul://pain-dev-yama`，按需通过 `--consul_agent_addr=http://127.0.0.1:8500` 指定代理。pctl 的本地部署不依赖 Consul，也不代为注册外部服务。

手动向 Yama 注册的节点会出现在控制台的“外部成员”和 `pctl --json cluster show dev` 的 `data.external_members` 中。外部 Asura 和受管 Asura 参与相同的分片放置和多数派计算。由 pctl 部署在远程机器的进程也属于受管实例。集群停机时需要单独停止外部进程。

`sad yama register-node` 首次注册只需角色和监听地址。`--role` 接受 `asura` 和 `oni`，与 `sad` 和 `pctl --json` 返回的 `node.role` 一致。Asura 和 Oni 各自从 1 开始编号。同一地址只能注册一种角色，相同角色重复注册沿用原编号。外部节点换地址时，确认旧实例已离线，在 `sad yama register-node` 中用 `--id` 指定原编号，用 `--machine`、`--rack`、`--region` 和 `--zone` 保留原有的主机及位置标签。仍有 Raft 副本分配的 Asura 不能直接换址。当前没有节点凭据和管理员鉴权，请将服务端口限制在可信网络内。

pctl 用集群号和注册返回的 `node.id` 启动 Asura 和 Oni，两者都必须非零。Asura 使用 `--pain_asura_cluster_id` 和 `--pain_asura_id`，Oni 使用 `--pain_oni_cluster_id` 和 `--pain_oni_id`。成员无需配置 Yama 地址。各机的 daemon 将编号保存在实例目录的 `node-id.json` 中。外部成员和受管实例共用编号序列，不能根据 `oni-2` 等名称推算编号。

确保每个 Yama 副本都能访问所有注册地址。默认由 Leader 每 1000 毫秒调用一次 `Heartbeat`，连续 5000 毫秒没有有效响应就将成员视为离线，保留注册记录。在 Yama 上通过 `--pain_yama_heartbeat_interval_ms` 和 `--pain_yama_heartbeat_timeout_ms` 调整间隔与超时。间隔必须为正且小于超时。

Asura 和 Oni 的 `/health` 仅反映进程本身的健康状态。通过 `instances[].membership.online` 确认当前 Leader 是否探测到该成员。Yama 不可用时，已保存编号的成员仍可用 `instance start` 或 `instance restart` 独立启动。重启的 Asura 需等 Yama 恢复后通过 `AssignReplicas` 重新下发副本。

### 手动部署三个 Yama 副本

Yama 使用 braft 选主和复制数据。默认只有本机一个副本。手动部署多个副本时，使用同一个非零集群号和同一份固定的 `--pain_yama_raft_peers` 列表。每个副本的监听地址都要列入其中。Raft 与业务 RPC 共用端口。

本机验证时，在三个独立的工作目录分别运行下列命令，把 `port` 依次设为 `9201`、`9202` 和 `9203`。仅在首次部署空目录时传入 `--pain_yama_create_if_missing`。重启时沿用原地址、配置和目录。

```bash
port=9201
yama --pain_yama_cluster_id=1 --pain_yama_create_if_missing \
    --pain_yama_listen_address="127.0.0.1:$port" \
    --pain_yama_raft_peers=127.0.0.1:9201,127.0.0.1:9202,127.0.0.1:9203
```

用 `curl -i http://127.0.0.1:9201/health` 逐个检查。只有完成恢复且持有有效租约的 Leader 返回 HTTP 200，其余副本返回 503。`/health?replica=1` 仅检查副本进程是否响应。查询集群可运行 `sad yama get-cluster --host list://127.0.0.1:9201,127.0.0.1:9202,127.0.0.1:9203`。使用 Consul 时，为各副本配置这个 HTTP 健康检查，只向客户端发布检查通过的地址。切主期间请求可能暂时失败，发现新 Leader 后可用相同角色和地址重试注册。

### 手动管理独立实例

使用 pctl 时，部署命令会完成注册和初始化。手动部署时，将 `output/bin` 的绝对路径加入两个终端的 `PATH`，在同一个空目录中操作。每个进程使用独立的子目录。

先在第一个终端启动 Yama，保持进程运行。这里给独立测试集群分配编号 1。首次部署在空目录使用 `--pain_yama_create_if_missing`。重启时移除此参数，保留原 `--pain_yama_cluster_id` 和原工作目录。可用 `--pain_yama_data_path` 指定目录，默认是 `data`。

```bash
mkdir -p yama
(cd yama && exec yama --pain_yama_cluster_id=1 --pain_yama_create_if_missing \
    --pain_yama_listen_address=127.0.0.1:8201 --pain_base_tracer_otlp_http_exporter_enable=false)
```

等 Yama 的 `/health` 返回 HTTP 200 后，在第二个终端注册一个 Asura 和一个 Oni，再启动这两个节点。新集群的两个角色都从 1 开始编号。使用已有集群时，请替换为实际集群号和各自注册返回的 `node.id`。

```bash
yama_address=127.0.0.1:8201
sad_yama() {
    sad --log-level error --no-trace-export yama "$@" --host "$yama_address"
}
mkdir -p asura oni
sad_yama register-node --role asura --endpoint 127.0.0.1:8001
sad_yama register-node --role oni --endpoint 127.0.0.1:8101

(cd asura && exec asura --pain_asura_cluster_id=1 --pain_asura_id=1 --pain_asura_listen_address=127.0.0.1:8001 --pain_base_tracer_otlp_http_exporter_enable=false) &
(cd oni && exec oni --pain_oni_cluster_id=1 --pain_oni_id=1 --pain_oni_listen_address=127.0.0.1:8101 --pain_base_tracer_otlp_http_exporter_enable=false) &
sad_yama get-cluster
```

检查 `get-cluster` 的 `nodes`，等两个成员的 `online` 均为 `true` 后，在同一终端初始化集群并创建单副本测试池。

```bash
sad_yama initialize-cluster
sad_yama create-pool --name streams --replicas 1
sad_yama get-pool --name streams
```

`sad yama create-pool` 返回当前 Yama 中的放置方案。等待 `get-pool` 显示 `ready` 后再访问。低层诊断命令 `sad --log-level error asura leader --group GROUP --peers IP:PORT,IP:PORT,IP:PORT` 可以直接查询指定组。日常文件访问只需 Pool 名称和路径。

两端可以独立加盘。下例先让 Oni 记录盘号，再向 Yama 登记。Oni 无需核对 Yama 授权。心跳响应包含未登记盘号时，Yama 在日志中记录这些盘号，正常更新同批已登记的盘。补登记后等下一次心跳即可。

```bash
disks=(--cluster-id 1 --oni-id 1 --index 2,5)
sad oni add-disk --host 127.0.0.1:8101 "${disks[@]}"
sad yama add-disk --host 127.0.0.1:8201 "${disks[@]}"
```

### 核对文件与副本编号

从 `get-pool` 结果获取集群号、Pool 号、目标路径所在的分片号及其 Leader 地址。`sad asura open` 在 `file_info.file_id` 中返回 32 位十六进制字符串。以下命令用于独立测试，传入的 ChunkID 必须是 48 位十六进制字符串，Oni 编号来自 `get-cluster` 中目标成员的 `node.id`。

```bash
sad asura open --host "$asura_leader" --cluster-id "$cluster_id" --pool-id "$pool_id" \
    --partition-id "$partition_id" --path /db/t042/wal
sad oni create-chunk --host "$oni_address" --oni-id "$oni_id" --chunk-id "$chunk_id"
sad oni query-chunk --host "$oni_address" --chunk-id "$chunk_id"
```

`sad oni query-chunk` 返回的 `chunk_options.oni_id` 应与创建时传入的 `--oni-id` 一致。重复创建相同副本会保留已写内容。`CreateChunk` 不返回新编号。当前可用这些命令诊断单个副本，SDK 的端到端分配、PG 放置与盘位授权仍在设计中。

## 管理数据库

一台管理机的 CLI 和 Rinne 共用一个管理目录和一个数据库。本机默认使用随程序提供的 SQLite，第一次访问管理库时在 `$PCTL_HOME/pctl.sqlite3` 建库，启用 WAL 和外键。请使用本地文件系统。纯远程部署也由管理机保存配置，工作节点无需数据库账号。

使用 MySQL 8.0.16 及以上版本或 PostgreSQL 时，先准备独立的空数据库，给管理账号建表和读写权限。在首次使用前将以下配置写入管理机的 `$PCTL_HOME/pctl.toml`。

```toml
[database]
url_file = "manager-db.url"
```

相对路径从 `PCTL_HOME` 解析。由部署账号创建权限为 `0600` 的普通文件 `manager-db.url`，只写一行连接串。以下示例中的账号、口令和主机名需要替换，特殊字符按 URL 编码。

- `mysql://pctl:password@db.example.com:3306/pain?root_cert_path=/etc/pain/mysql-ca.pem`
- `postgresql://pctl:password@db.example.com:5432/pain?sslmode=require`

MySQL 示例中的 `root_cert_path` 指向管理机上的 CA 证书。PostgreSQL 示例使用程序内置的公共根证书验证服务器。

用 `pctl --json cluster list` 检查连接，新库返回空列表。每个库只供一台管理机使用。保管好数据库、`catalog-id.json`、管理目录下的程序和部署文件。连接失败、身份不符、丢库或发现旧格式时，恢复原库和对应目录。程序不会自动另建空库接管已有部署。管理库使用 schema 3，旧库和文件目录不支持就地迁移。测试新版本请使用空管理目录、空库和未登记的机器。

库中保存机器登记、集群号、布局、实例端口、模板、持久参数、部署包信息和锁定版本。准备机器逐台提交。保存集群配置时同时预留端口，停机不释放端口。删除集群完成后释放名称和端口，保留机器登记。配置的 `revision` 在编辑、扩容或更改持久参数时递增，各机 daemon 只缓存提交后的配置。临时参数不写库。扩容的目标布局、配置版本和操作记录在同一事务中提交。操作、步骤和事件也保存在管理库。事件单独提交，写入失败或过期都不影响操作结果。删除集群时一并清理对应部署的操作与事件。

### 设置事件保留期

在管理机的 `$PCTL_HOME/pctl.toml` 增加以下配置。只使用 SQLite 时可以只写这一节。

```toml
[events]
retention_days = 7
```

默认保留最近 7 天，可设为 3、30、90 或其他正整数。一天按滚动的 24 小时计算，以 `received_ms` 为准。配置无效时返回错误，不清理数据。查询立即排除过期事件。追加事件时清理当前部署的过期记录。Rinne 在启动时及运行期间每分钟也会清理过期记录，覆盖空闲部署。每次每个部署最多删除最早的 256 条过期记录。清理下界只前进，延长保留期不会恢复下界之前的记录。服务日志独立轮转。

## 版本与目录

| 内容 | 版本来源 | 安装或更新 |
| --- | --- | --- |
| 管控包 | [管控工作区](../../pctl/Cargo.toml) | `./z.py install management` 安装以下三个程序 |
| 命令行 `pctl` | `pctl --json version` | `./z.py install pctl` |
| Web 控制台 `rinne` | `rinne --json version` | `./z.py install rinne` |
| 机器 daemon | `pctl-daemon --json version` | `./z.py install pctl-daemon` |
| 核心及 sad | [src/pain-core.json](../../src/pain-core.json) | `./z.py install core` |

三个管控程序分别报告自身版本和 SHA-256 摘要。`GET /api/v1/version` 返回正在运行的 Rinne 版本和摘要。只有编译 `rinne` 时需要 Node.js 和 npm，建议使用 Node.js 20 或更高版本。首次构建自动按锁文件安装前端依赖，静态资源只编译进 `rinne`。运行时无需 Node.js。

可按名称单独构建，例如 `./z.py build pctl pctl-daemon` 或 `./z.py build rinne`。`./z.py build` 和 `./z.py test` 默认使用 `debug+asan`，也可传 `--preset debug` 或 `--preset relwithdbg`。运行 `./z.py test --preset cov` 可在 `build/cov/` 下单独生成覆盖率报告。`./z.py install` 的核心使用 `relwithdbg`，管理包使用 Cargo 的 release 模式。管控程序逐个原子替换，安装时可用 `DESTDIR` 指定安装根目录，文件放在其 `bin/` 下。

`pctl version` 显示管理端默认安装的核心版本。用 `pctl package list` 查看导入的包。首次部署时，pctl 校验核心包的 `management_api = 9` 和四个可执行文件，再把副本安装到集群的 `bin/`。`pctl cluster show dev` 显示该集群锁定的版本。重新安装管理包或核心包不会替换已有集群的副本。当前没有就地升级数据或滚动升级功能。

节点配置快照使用 schema 5。先在独立的空管理目录和未登记的机器上测试新版本。请保留旧部署、数据和配套程序。

`--home` 优先于 `PCTL_HOME`，默认目录为 `~/deployment/pain`。`--core-dir` 优先于 `PCTL_CORE_DIR`，默认搜索当前可执行文件所在目录。Web 在启动时记住两个目录。使用自定义核心包时，应包含同一发行版的 `pain-core.json`、`yama`、`asura`、`oni` 和 `sad`。请使用可信来源的二进制文件。Debug 构建体积较大，管理端和各目标机器均需预留程序副本和数据空间。管理库记录部署 ID、集群号、每台机器的地址和机器 ID，以及实例分配。daemon 按本机 ID 选择实例。

创建或复制配置时，pctl 在管理库中单独提交并预留一个正的 32 位集群号。编辑保留编号，删除后不回收。请勿从旧备份单独回退计数器。不同管理目录独立编号，需要互认对象 ID 的集群必须协调编号空间。

```text
$PCTL_HOME/
  catalog-id.json        管理端 ID，供各机器核对归属
  pctl.sqlite3           默认管理数据库
  pctl.toml              可选的管理数据库设置
  machines/<IPv4>/       按机器串行准备时使用的锁目录
  daemon/                守护进程设置、PID 记录和启动日志
  web/                   控制台设置、PID 记录和启动日志
  packages/<sha256>/     管理端保存的已导入部署包
  monitoring/targets.json
  clusters/dev/
    yama.servers         供 SDK 使用的 Yama 发现地址
    bin/                 管理端锁定的核心发行版
  nodes/<deployment_id>/ 各机器的 daemon 仅为本机承担的部署创建此目录
    cluster.json         已提交的版本化配置快照，含实例持久参数
    bin/                 用于启动本机实例的核心程序
    yama-1/              PID 记录和日志
    asura-1/             data/<group>/ 下的分片日志、快照与元数据
      node-id.json       Yama 分配的 Asura 编号
    asura-2/
    asura-3/
    oni-1/               PID 记录和日志
      node-id.json       Yama 分配的 Oni 编号
```

管理端把部署文件放在 `clusters/<名称>/`。所有机器的实例目录都在本机 `nodes/<部署 ID>/` 下。管理机上的 daemon 核对配置后优先用硬链接复用已锁定的核心程序，跨文件系统时复制。远端 daemon 通过 HTTP 接收核心包。

控制台的 HTTP 接口在 `pctl/web/src/api.rs`，CLI 入口在 `pctl/cli/src/main.rs`，共享操作在 `pctl/src/management.rs`。部署包校验在 `package.rs`，daemon 的 HTTP 接口在 `pctl/daemon/src/server.rs`，节点操作在 `node.rs`，事件记录在 `events.rs`，OTLP 接收和后台拉取分别在 `events/otlp.rs` 和 `events/relay.rs`，模板管理在 `template.rs`。角色参数的默认值、校验和合并在 `flags.rs`，在线读写和实例覆盖在 `runtime.rs`。Web 代码在 `pctl/web`，进程身份校验在 `process.rs`，布局及端口分配在 `store.rs`，数据库事务和表结构在 `catalog/`，启停顺序和风险判断在 `lifecycle.rs`，核心启动参数与 `sad` 协议在 `core.rs`。修改核心参数时先检查适配代码和 `management_api`，独立于 Web 版本和 CLI 的 `api_version`。

## JSON 接口与 AI agent

项目技能见 [pain-pctl](../../.agents/skills/pain-pctl/SKILL.md)。CLI 可脱离 Web 使用，脚本应解析 JSON 和退出码。以下是成功响应的结构示例。

```json
{"api_version":2,"ok":true,"data":{"clusters":[],"unavailable":[]}}
```

`cluster list` 把无法读取的配置列在 `unavailable` 中，其他集群仍可管理。`pctl --json cluster show dev` 提供 `state`、`busy`、`endpoint`、`yama_leader`、`cluster_id`、`initialized`、`pools`、`topology_error`、`instances` 和 `deployment`。`instances[].membership` 显示节点注册与心跳状态，`pools[].partitions` 显示各个 Raft 组。Yama 不可查询时，成员状态和 Pool 信息为 `null`。进程状态区分 `running`、`stopped`、`unhealthy`、`exited` 和 `unknown`。`transition` 表示进行中的启动或停止。

`GET /api/v1/clusters/dev/instances/asura-1/flags` 返回 `pid` 和 `flags`。每项包含参数名、可选值、当前值 `value`、下次启动值 `startup`、角色值 `role_value` 和在线修改能力 `reloadable`。向同一路径 POST 时，提交 `name`、`value`、布尔值 `persist`、读取时的 `pid` 和原值 `expected`。进程或原值变化时返回 HTTP 409，请重新读取后核对。

`deployment` 对应控制台展示的最近操作，没有记录时为 `null`。其中的 `revision` 是执行时的配置版本。编辑草稿会清空最近操作的展示。部署失败后停止残留进程仍保留原失败信息。完整记录见[操作历史](#操作详情与事件)。每次操作还有 `operation_id`、`action` 和可选的 `instance`。`steps` 按 `step_no` 排序，含步骤类型 `kind` 和涉及的实例。操作与步骤都有 `status`、`started_at_ms`、`finished_at_ms` 和 `error`。执行中为 `running`，结束时间为 `null`。结束后为 `succeeded`、`failed` 或 `interrupted`。操作详情另含 `error_code` 和可用的 `output`。

集群和实例的 `stop_warning` 说明停机风险，`stop_impact` 提供对应的类型和参数。需要二次确认时，`error.reason` 和 `error.impact` 包含执行前重新核对的风险。控制台据此用当前语言显示提示，保留日志、命令行参数和底层诊断原文。

失败时进程返回非零退出码，读取 `error.code` 与 `error.message`。`confirmation_required` 还包含 `reason` 和 `confirm`，只有获得用户对相应目标和风险的授权后才能传入 `--confirm`。`conflict` 可能表示端口被占用、操作并发或版本不兼容。先读最新状态和具体错误，避免并发重试。将日志当作诊断数据处理。

## 可选监控

使用 Linux 上的 Docker Compose。先启动带监控链接的控制台，确保挂载目录已创建。下面的命令只把界面开放在回环地址。

```bash
pctl web start --listen 127.0.0.1:8080 --monitoring
docker compose -f deploy/monitoring/compose.yml up -d
pctl cluster create traced --machine 127.0.0.1 --tracing true
pctl cluster deploy traced
```

- [Jaeger](https://www.jaegertracing.io/docs/2.23/getting-started/) 使用本机 OTLP HTTP 端口 4318，界面端口为 16686。默认追踪存储在内存中。CLI 创建的集群默认关闭追踪，带 `--monitoring` 的 Web 在新建表单里默认勾选追踪。
- [Prometheus](https://prometheus.io/docs/prometheus/latest/installation/) 使用主机网络访问 `/brpc_metrics`，界面端口为 9090。按 `cluster`、`role`、`process` 标签区分目标。待部署草稿不进入采集列表。已停止的进程仍保留在列表中，删除集群时移除。
- 内网访问监控界面时，把 `PCTL_MONITOR_HOST` 设为与控制台相同的本机私有 IP。Compose 和 `pctl` 应使用相同的 `PCTL_HOME` 绝对路径。`--monitoring` 只显示链接和设置表单默认值。监控容器由 Compose 管理，使用 `docker compose -f deploy/monitoring/compose.yml down` 停止。

## 排查与验证

部署失败时先看详情中的最后一个步骤。检查选中的部署包、远程 Agent 监听地址、目标端口、磁盘空间以及相关进程的两类日志。失败后保留已有目录和已启动进程，排除问题后可以重试部署。若尚未安装核心，可以直接编辑配置。已安装核心后可增加 Asura、Oni。缩容或移动已有实例需要另建集群。

实例状态为 `unknown` 时先检查该机的 `pctl-daemon` 是否运行、接口是否可达。再检查 `pid.json`、工作目录和进程身份。`pctl-daemon` 在使用 pidfd 发送退出信号前核验系统启动 ID、进程启动时间、程序路径和工作目录。身份不符会拒绝发信号。进程在 15 秒内未退出时返回错误，请检查日志和实际进程状态。

<!-- repository-only -->

在仓库根目录按需运行以下验证。真实进程测试使用临时目录，顺序执行，避免端口冲突。`test_pctl_integration` 在回环地址验证多集群部署以及三副本和五副本 Yama 的故障恢复。`test_pctl_network` 使用独立 Docker 网桥和四个 Ubuntu 24.04 容器，三台远端只挂载 `pctl-daemon`，验证跨主机部署、扩容、Yama 切主后的 SDK 访问、读取日志和停服，无需发布宿主机端口。`test_pctl_monitoring` 会临时占用回环端口 4318、16686 和 9090，需安装 Docker Compose。

```bash
./z.py lint pctl  # 需要本机 Rust 1.89+、Cargo、rustfmt 和 Clippy
./z.py test test_pctl
./z.py install management
./z.py test test_pctl_package  # 单独验证管理包、内嵌资源和运行时替换
./z.py install
./z.py build pain_demo
./z.py test test_pctl_integration
./z.py test test_pctl_network
./z.py test test_pctl_monitoring
```

浏览器测试需要 Node.js、Playwright 和 Chromium，可在临时目录安装测试依赖。已有 Chromium 时可设置 `PCTL_BROWSER_EXECUTABLE`，设置 `PCTL_SCREENSHOTS` 可保存各步骤截图。

```bash
browser_dir=$(mktemp -d)
npm install --prefix "$browser_dir" playwright
"$browser_dir/node_modules/.bin/playwright" install chromium
NODE_PATH="$browser_dir/node_modules" ./z.py test test_pctl_browser
```

默认浏览器回归在本机回环地址启动临时 Rinne 和 daemon。要在三台专用测试机上执行，请在第一台机器使用独立的空数据目录启动 Web，确保测试端口可用，并准备好从第一台到另外两台的免密 SSH，或提前在这两台用第一台的管理端 ID 启动 Agent。设置 `PCTL_BROWSER_NODES=10.0.0.11:8080,10.0.0.12:8080,10.0.0.13:8080`，可选 `PCTL_BROWSER_HOSTS=node01,node02,node03` 测试主机名。该模式会实际部署、建池、扩容、启停并删除本次创建的测试集群，需先执行 `./z.py build pain_demo` 供 SDK 验证。可用 `PCTL_BROWSER_PACKAGE` 指定要实际上传的 .tar.gz 或 .tgz 文件。测试后各机的 pctl 服务和已导入的包仍保留。
